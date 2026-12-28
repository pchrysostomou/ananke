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
use ananke_raft::apply::{Command, Outcome, user_key, user_key_of};
use ananke_raft::client::{Reply, Request};
use bytes::Bytes;

use crate::client::{RangedRequest, RangedResponse};
use crate::descriptor::{FIRST_GENERATION, RangeDescriptor};
use crate::range::RangeId;
use crate::range_variant::{RangeVariant, RangeVariants};
use crate::registry::NodeRecord;
use crate::system::{META_RANGE, ROOT_RANGE};

/// How long the operators of the directed runs let a move go on. At their first look after it that
/// still finds the old voters they say that it came to nothing. SHARD.md §8's bound on a move is
/// this and the time that a range may take to have a leader again
/// ([`MOVE_BOUND`](crate::invariants::MOVE_BOUND)).
// D-234
pub const PATIENCE: Duration = Duration::from_secs(2);

/// The result of checking eligibility and sending the change.
///
/// A refusal says what the operator can do about it: [`Occupied`](Self::Occupied) and
/// [`Unavailable`](Self::Unavailable) are worth asking again, [`Changed`](Self::Changed) with a
/// descriptor that was read anew, and [`Ineligible`](Self::Ineligible) not at all.
// D-234: `Occupied` and `Changed`.
#[derive(Debug)]
pub enum MoveStart {
    /// The move is none that this range can make, or the destination is draining. Waiting changes
    /// neither.
    Ineligible,
    /// The destination still holds a replica of the range, which the range does not name. Waiting
    /// helps: the node deletes such a replica by itself once the range's leader has told it that it
    /// is out (SHARD.md §7, step 5).
    // D-234
    Occupied,
    /// The range's leader has another descriptor than the one given. Waiting does not help, and
    /// reading the descriptor again does. An earlier move that the operator gave up may have
    /// completed since, and then the new one says so.
    // D-234
    Changed,
    /// Discovery or the authoritative read did not return usable evidence.
    Unavailable,
    /// One change was sent. Keep the attempt until its terminal observation.
    Started(MoveAttempt),
}

/// The operator's record of a single attempted move.
#[derive(Debug)]
pub struct MoveAttempt {
    range: RangeId,
    generation: u64,
    /// The first key of the range's span, for a lookup of meta. The range holds it for as long as
    /// it lives, since a split takes the right end away.
    // D-245: an operator that hears no leader reads the descriptor again.
    key: Bytes,
    from: ServerId,
    to: ServerId,
    voters: Vec<ServerId>,
    /// Whether the incoming voter is still to be asked for: always false but under
    /// [`RangeVariant::RemoveBeforeCaughtUp`], whose first change only removes.
    // D-168
    awaiting_add: bool,
    endpoints: BTreeSet<SocketAddr>,
    leader: SocketAddr,
    deadline: Instant,
    phase: RebalancePhase,
}

impl MoveAttempt {
    /// The address of the range's leader, which the change was sent to.
    // PROPOSED(D-253)
    #[must_use]
    pub fn leader(&self) -> SocketAddr {
        self.leader
    }

    fn record<E: Environment>(&mut self, env: &E, phase: RebalancePhase) {
        self.phase = phase;
        env.trace(TraceEvent::RebalanceMove {
            range: self.range.get(),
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

    /// The driver with the range layer's known bugs `variants`, for a test: it reads
    /// [`RangeVariant::RemoveBeforeCaughtUp`] and [`RangeVariant::MoveNeverRetried`], the
    /// rebalancer's own.
    // D-168
    // D-234: the second.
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

    /// Registers `id` at `address` in range 0 (SHARD.md §2, Q8), which a move onto a node outside
    /// the bootstrap needs: the leader puts the address from there into the configuration that
    /// takes the node in. Says whether range 0 answered with that very record. No answer leaves it
    /// open, and to ask again does no harm. The record is read first, since the command names the count
    /// that it is made for ([`NodeRecord::changes`]).
    ///
    /// # Errors
    ///
    /// A socket error, a malformed record, or an exhausted request sequence.
    // D-239
    pub async fn register_node(&mut self, id: ServerId, address: SocketAddr) -> io::Result<bool> {
        let roots = self.roots.values().copied().collect();
        // D-277
        let lookup = Command::LookupNode { node: id.0 };
        let Some((_, held)) = self
            .read(&roots, ROOT_RANGE, FIRST_GENERATION, lookup)
            .await?
        else {
            return Ok(false);
        };
        let held = held.map(|bytes| NodeRecord::decode(&bytes)).transpose()?;
        let command = Command::AddNode {
            node: id.0,
            address: Bytes::from(address.to_string()),
            replaces: Some(held.map_or(0, |record| record.changes)),
        };
        let Some((_, Some(value))) = self
            .read(&roots, ROOT_RANGE, FIRST_GENERATION, command)
            .await?
        else {
            return Ok(false);
        };
        // Range 0 answers with the record that the command asks for or with nothing, so no answer to
        // an `AddNode` says that the node is to go.
        Ok(NodeRecord::decode(&value)?.address == address)
    }

    /// The descriptor that the meta range has of the range which holds `key`, a key as a client
    /// writes it. Meta can lag, so [`begin`](Self::begin) asks the range's leader whether it still
    /// holds. `None` where nobody answered, or where the answer's span does not have the key.
    ///
    /// # Errors
    ///
    /// A socket error, a malformed descriptor, or an exhausted request sequence.
    // D-239
    pub async fn range_for_key(&mut self, key: Bytes) -> io::Result<Option<RangeDescriptor>> {
        let roots = self.roots.values().copied().collect();
        let encoded = user_key(&key);
        let Some((_, Some(value))) = self
            .read(
                &roots,
                META_RANGE,
                FIRST_GENERATION,
                Command::Lookup { key },
            )
            .await?
        else {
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

    /// Where server `id` is: the operator knows the root voters, and the root registered the
    /// others.
    async fn address(&mut self, id: ServerId) -> io::Result<Option<SocketAddr>> {
        if let Some(addr) = self.roots.get(&id) {
            return Ok(Some(*addr));
        }
        Ok(self.lookup(id).await?.map(|record| record.address))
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

    /// The descriptor of the attempt's range as meta has it now. From here on the attempt asks the
    /// voters that it names too, beside those that it asked before. `None` if meta did not answer.
    // D-245: an operator that hears no leader reads the descriptor again.
    async fn located_again(
        &mut self,
        attempt: &mut MoveAttempt,
    ) -> io::Result<Option<RangeDescriptor>> {
        // Meta is a system range, so its voters are the root's.
        let meta = self.roots.values().copied().collect();
        let key = attempt.key.clone();
        let found = self
            .read(&meta, META_RANGE, FIRST_GENERATION, Command::Lookup { key })
            .await?;
        let Some((_, Some(value))) = found else {
            return Ok(None);
        };
        let now = RangeDescriptor::decode(value)?;
        if now.range != attempt.range {
            return Ok(None);
        }
        for id in &now.voters {
            if let Some(addr) = self.address(*id).await? {
                attempt.endpoints.insert(addr);
            }
        }
        Ok(Some(now))
    }

    /// Check the descriptor supplied by meta against the range leader and the
    /// destination's own inventory. Send one replacement to the confirming leader.
    /// The caller supplies the observation bound for this workload (Q39).
    ///
    /// This is also how a move that came to nothing is begun again. There is no other way in: a
    /// destination that holds a replica is refused, whoever put it there.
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
        let Some(voters) = initial.moved_voters(from, to) else {
            return Ok(MoveStart::Ineligible);
        };
        let range = initial.range;
        let generation = initial.generation;
        let Some(key) = user_key_of(&initial.start).map(Bytes::copy_from_slice) else {
            return Ok(MoveStart::Ineligible);
        };
        let Some(target) = self.lookup(to).await? else {
            return Ok(MoveStart::Unavailable);
        };
        // The one look at whether the node is to go. A `RemoveNode` that takes effect after it is not
        // seen, and the node gets a replica. A rebalancer moves that one off again, and says anew that
        // the node is empty (SHARD.md §7).
        if target.draining {
            return Ok(MoveStart::Ineligible);
        }
        let probed = self
            .read(
                &BTreeSet::from([target.address]),
                range,
                generation,
                Command::ProbeReplica,
            )
            .await?;
        let Some((_, held)) = probed else {
            return Ok(MoveStart::Unavailable);
        };
        let mut endpoints = BTreeSet::new();
        for id in &initial.voters {
            let Some(addr) = self.address(*id).await? else {
                return Ok(MoveStart::Unavailable);
            };
            endpoints.insert(addr);
        }
        let Some((leader, descriptor)) = self.descriptor(&endpoints, range, generation).await?
        else {
            return Ok(MoveStart::Unavailable);
        };
        if descriptor != *initial {
            return Ok(MoveStart::Changed);
        }
        // D-234: only now does the replica say that waiting helps. Before the leader's word it can
        // be a voter's, of a move that completed after all.
        if held.is_some() {
            return Ok(MoveStart::Occupied);
        }
        let deadline = self.deadline(bound)?;
        // D-168: the variant asks for the removal alone, and `poll` for the addition.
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
            range,
            generation,
            key,
            from,
            to,
            voters,
            awaiting_add,
            endpoints,
            leader,
            deadline,
            phase: RebalancePhase::Began,
        };
        attempt.record(&self.env, RebalancePhase::Began);
        Ok(MoveStart::Started(attempt))
    }

    /// Observe completion from the moved range's leader. An accepted request
    /// alone supplies no evidence. An unanswered read can be retried after a heal.
    ///
    /// The range can have other voters by now than when the move began, since an earlier move that
    /// the operator gave up can complete after all. Its leader is then one that the operator does
    /// not know. So an operator that hears no leader within its patience reads the descriptor again
    /// from meta, and asks the voters that it names too. If no leader answers then either, meta's
    /// word is enough to say that the move came to nothing: a range that is past the generation of
    /// the move, with other voters than the move was for, takes no such request any more; one that
    /// it took before can still complete.
    ///
    /// # Errors
    ///
    /// A socket error, malformed descriptor, or exhausted request sequence.
    pub async fn poll(&mut self, attempt: &mut MoveAttempt) -> io::Result<RebalancePhase> {
        if attempt.phase != RebalancePhase::Began {
            return Ok(attempt.phase);
        }
        let (range, generation) = (attempt.range, attempt.generation);
        let mut heard = self
            .descriptor(&attempt.endpoints, range, generation)
            .await?;
        let mut left_behind = false;
        // D-245: an operator that hears no leader reads the descriptor again.
        if heard.is_none()
            && self.env.clock().now() >= attempt.deadline
            && let Some(now) = self.located_again(attempt).await?
        {
            left_behind = now.generation > generation
                && now.voters != attempt.voters
                && !attempt.awaiting_add;
            heard = self
                .descriptor(&attempt.endpoints, range, generation)
                .await?;
        }
        if let Some((leader, observed)) = heard {
            if observed.generation > attempt.generation && observed.voters == attempt.voters {
                attempt.record(&self.env, RebalancePhase::Done);
                return Ok(attempt.phase);
            }
            if attempt.awaiting_add
                && observed.generation == attempt.generation + 1
                && observed
                    .voters
                    .iter()
                    .eq(attempt.voters.iter().filter(|id| **id != attempt.to))
            {
                // D-168: the removal is in force, so the variant asks for the addition.
                let voters = attempt.voters.iter().map(|id| id.0).collect();
                self.send(
                    &BTreeSet::from([leader]),
                    attempt.range,
                    observed.generation,
                    Command::Change { voters },
                )
                .await?;
                attempt.awaiting_add = false;
                return Ok(attempt.phase);
            }
            left_behind = observed.generation >= attempt.generation;
        }
        // D-234: the variant waits on, and says nothing.
        if left_behind
            && self.env.clock().now() >= attempt.deadline
            && !self.variants.contains(RangeVariant::MoveNeverRetried)
        {
            attempt.record(&self.env, RebalancePhase::Abandoned);
        }
        Ok(attempt.phase)
    }
}
