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
use crate::identity::Named;
use crate::merge::merged_away;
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
    /// The range as the operator had it when it asked, to compare with what meta has since.
    // D-286
    own: Box<RangeDescriptor>,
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

    /// What `found`, which meta has for the range's first key, says of the range. `None` if it says
    /// nothing: meta is behind, and has the range that this one was split off, or a range beside it.
    // D-286
    fn located(&self, found: RangeDescriptor) -> Option<Located> {
        if found.range == self.range {
            return Some(Located::At(found));
        }
        merged_away(&self.own, &found).then_some(Located::Ended)
    }
}

/// Where meta has the range of a move whose operator hears no leader.
// D-286
#[derive(Debug, PartialEq, Eq)]
enum Located {
    /// On the voters of this descriptor.
    At(RangeDescriptor),
    /// Nowhere: another range has its keys, since the range was merged away.
    Ended,
}

/// A serial operator connection. The root voters locate registered peers.
/// Each attempt has its own identity and deadline and can be polled independently.
pub struct MoveDriver<E: Environment> {
    env: E,
    socket: Named<E>,
    roots: BTreeMap<ServerId, SocketAddr>,
    /// Where nodes are that range 0 has only by their names ([`Self::with_places`]).
    places: BTreeMap<ServerId, SocketAddr>,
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
        Self::bind_as(env, listen, client, roots, timeout, Named::plain).await
    }

    /// [`Self::bind`], for a cluster whose nodes know who they are: each request has a client's head.
    ///
    /// # Errors
    ///
    /// Those of [`Self::bind`].
    // D-309
    pub async fn bind_named(
        env: E,
        listen: SocketAddr,
        client: u64,
        roots: BTreeMap<ServerId, SocketAddr>,
        timeout: Duration,
    ) -> io::Result<Self> {
        Self::bind_as(env, listen, client, roots, timeout, Named::client).await
    }

    async fn bind_as(
        env: E,
        listen: SocketAddr,
        client: u64,
        roots: BTreeMap<ServerId, SocketAddr>,
        timeout: Duration,
        speaks: fn(E, <E::Net as Network>::Socket) -> Named<E>,
    ) -> io::Result<Self> {
        if roots.is_empty() || timeout.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "move driver needs root voters and an RPC timeout",
            ));
        }
        let socket = speaks(env.clone(), env.net().bind(listen).await?);
        Ok(Self {
            env,
            socket,
            roots,
            places: BTreeMap::new(),
            client,
            seq: 0,
            timeout,
            variants: RangeVariants::correct(),
        })
    }

    /// The driver with the address of each node beyond the root voters. Where the nodes know who they
    /// are, range 0 has the name of each, and only a node turns a name into a place.
    // D-327
    #[must_use]
    pub fn with_places(mut self, places: BTreeMap<ServerId, SocketAddr>) -> Self {
        self.places = places;
        self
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
            store: None,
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

    /// Where server `id` is: the operator knows the root voters and its own places, and the root
    /// registered the others.
    async fn address(&mut self, id: ServerId) -> io::Result<Option<SocketAddr>> {
        if let Some(addr) = self.roots.get(&id).or_else(|| self.places.get(&id)) {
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

    /// Where meta has the attempt's range now. From here on the attempt asks the voters that meta
    /// names too, beside those that it asked before. `None` if meta did not answer, or is behind.
    // D-245: an operator that hears no leader reads the descriptor again.
    async fn located_again(&mut self, attempt: &mut MoveAttempt) -> io::Result<Option<Located>> {
        // Meta is a system range, so its voters are the root's.
        let meta = self.roots.values().copied().collect();
        let key = attempt.key.clone();
        let found = self
            .read(&meta, META_RANGE, FIRST_GENERATION, Command::Lookup { key })
            .await?;
        let Some((_, Some(value))) = found else {
            return Ok(None);
        };
        let located = attempt.located(RangeDescriptor::decode(value)?);
        if let Some(Located::At(now)) = &located {
            for id in &now.voters {
                if let Some(addr) = self.address(*id).await? {
                    attempt.endpoints.insert(addr);
                }
            }
        }
        Ok(located)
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
        let there = self.places.get(&to).copied().unwrap_or(target.address);
        let probed = self
            .read(
                &BTreeSet::from([there]),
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
        endpoints.insert(there);
        let mut attempt = MoveAttempt {
            range,
            generation,
            key,
            own: Box::new(initial.clone()),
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
    /// A range that was merged into its left neighbour has no leader any more, and meta names another range
    /// for its keys. Then the move is over too. It can have completed before the merge, and nobody is left
    /// who could say so.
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
        if heard.is_none() && self.env.clock().now() >= attempt.deadline {
            match self.located_again(attempt).await? {
                Some(Located::At(now)) => {
                    left_behind = now.generation > generation
                        && now.voters != attempt.voters
                        && !attempt.awaiting_add;
                    heard = self
                        .descriptor(&attempt.endpoints, range, generation)
                        .await?;
                }
                // D-286: a range that was merged away.
                Some(Located::Ended) => left_behind = true,
                None => {}
            }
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

#[cfg(test)]
mod tests {
    use super::*;
    use ananke_env::RangeState;

    /// A live descriptor of `range` from `start` to `end`.
    fn own(range: u64, (start, end): (&str, &str), generation: u64) -> RangeDescriptor {
        RangeDescriptor {
            range: RangeId(range),
            start: user_key(start.as_bytes()),
            end: user_key(end.as_bytes()),
            generation,
            voters: vec![ServerId(1), ServerId(2), ServerId(3)],
            state: RangeState::Live,
            since: 0,
        }
    }

    /// Range 8 was split off range 7 at `m`, and an operator asked for a move of it at generation 5.
    fn waits() -> MoveAttempt {
        MoveAttempt {
            range: RangeId(8),
            generation: 5,
            key: Bytes::from_static(b"m"),
            own: Box::new(own(8, ("m", "z"), 5)),
            from: ServerId(3),
            to: ServerId(4),
            voters: vec![ServerId(1), ServerId(2), ServerId(4)],
            awaiting_add: false,
            endpoints: BTreeSet::new(),
            leader: "10.0.0.1:1".parse().expect("an address"),
            deadline: Instant::ZERO,
            phase: RebalancePhase::Began,
        }
    }

    /// The left neighbour took the range in, or a range that had taken it in already. Then the merged range
    /// was split again, at the old boundary or below it.
    #[test]
    fn a_range_whose_first_key_another_one_has_since_is_gone() {
        for later in [
            own(7, ("a", "z"), 6),
            own(3, ("a", "z"), 7),
            own(9, ("m", "z"), 7),
            own(9, ("k", "z"), 7),
        ] {
            let said = waits().located(later.clone());
            assert_eq!(said, Some(Located::Ended), "{later:?}");
        }
    }

    /// The range itself, whatever became of it: as the operator knows it, moved, the left half of a split,
    /// merged with its right half again, and as it was before the request. What each says of the move is
    /// `poll`'s to decide.
    #[test]
    fn a_descriptor_that_names_the_range_says_where_it_is() {
        for at in [
            own(8, ("m", "z"), 5),
            own(8, ("m", "z"), 6),
            own(8, ("m", "t"), 6),
            own(8, ("m", "z"), 7),
            own(8, ("m", "z"), 4),
        ] {
            assert_eq!(waits().located(at.clone()), Some(Located::At(at)));
        }
    }

    /// Meta is behind and has the range that this one was split off. A range that shares the move's
    /// generation cannot have the key, so it proves nothing either.
    #[test]
    fn an_older_descriptor_of_the_neighbour_says_nothing() {
        for generation in [1, 4, 5] {
            let said = waits().located(own(7, ("a", "z"), generation));
            assert_eq!(said, None, "generation {generation}");
        }
    }

    /// The right half of a split of the range is another range above the move's generation, and so is its left
    /// neighbour after a move of its own. Neither has the first key.
    #[test]
    fn a_descriptor_without_the_first_key_says_nothing() {
        for beside in [own(9, ("t", "z"), 6), own(7, ("a", "m"), 9)] {
            assert_eq!(waits().located(beside.clone()), None, "{beside:?}");
        }
    }
}
