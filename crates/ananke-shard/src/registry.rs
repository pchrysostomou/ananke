//! Range 0's operator records (SHARD.md §§2 and 7, D-159).

use std::collections::BTreeMap;
use std::io;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::{ApplyEffect, Environment, Instant};
use ananke_raft::queue::Queue;
use ananke_raft::store::RaftStore;
use ananke_raft::types::{Configuration, Index, ServerId};
use ananke_storage::{Engine, Snapshot, WriteBatch};
use bytes::Bytes;

use crate::server::MetaJob;
use crate::{meta, system};

/// The address a frame to `to` goes to: the one configuration names, then the one that the
/// configuration of a range on this node carries, and then the one range 0 registered, once
/// this node has looked it up (SHARD.md §2, Q8; §7; D-159, D-NNN).
/// `None` is a node with no route to `to`, and that miss asks for the lookup.
///
/// The four senders that need a route ask here, so none can disagree with another about
/// whether there is one: the `raft` task's frames, a placeholder's rejection, which goes
/// back to its sender only where there is none (§5; D-180), the `snapshot` task, which
/// also takes no receive slot for a stream it has no route to answer, and the `meta`
/// task, which asks a range's voters whether the range dropped a replica of this node
/// (§7; D-166).
// D-180
// D-166: the `meta` task's reads.
pub(crate) fn route(
    configured: &BTreeMap<ServerId, SocketAddr>,
    lookup: Option<&PeerLookup>,
    to: ServerId,
    now: Instant,
) -> Option<SocketAddr> {
    configured
        .get(&to)
        .copied()
        .or_else(|| lookup?.address(to, now))
}

/// Raft frames and snapshot chunks share discoveries. A missing address
/// drops that send, as a lost packet would. The next replication attempt
/// uses the address learned from the root leader.
///
/// This half reads the cache and asks for what it misses. What writes it is
/// [`RootAnswers`], and the configurations of the ranges on this node
/// ([`PeerLookup::read`]).
#[derive(Clone)]
pub(crate) struct PeerLookup {
    cache: Arc<Mutex<Addresses>>,
    jobs: Queue<MetaJob>,
    retry: Duration,
}

/// The half of [`PeerLookup`] that writes the cache: the `meta` task's, for range 0's
/// answers to its lookups. There is one, and it is not `Clone`. What else teaches the node
/// an address is a range's configuration, and a leader put it there from an answer of this
/// kind (D-NNN). So every address in the cache is one that range 0 registered. The sender
/// of an append teaches it none, although a placeholder's rejection may go back to that
/// sender's address (SHARD.md §5; D-180).
// D-180
pub(crate) struct RootAnswers {
    cache: Arc<Mutex<Addresses>>,
}

#[derive(Default)]
struct Addresses {
    known: BTreeMap<ServerId, SocketAddr>,
    requested: BTreeMap<ServerId, Instant>,
}

impl PeerLookup {
    pub(crate) fn new(jobs: Queue<MetaJob>, retry: Duration) -> (Self, RootAnswers) {
        let cache: Arc<Mutex<Addresses>> = Arc::default();
        let answers = RootAnswers {
            cache: cache.clone(),
        };
        (Self { cache, jobs, retry }, answers)
    }

    pub(crate) fn address(&self, node: ServerId, now: Instant) -> Option<SocketAddr> {
        let mut cache = crate::server::lock(&self.cache);
        if let Some(address) = cache.known.get(&node) {
            return Some(*address);
        }
        if cache
            .requested
            .get(&node)
            .is_some_and(|sent| now.duration_since(*sent) < self.retry)
        {
            return None;
        }
        cache
            .requested
            .retain(|_, sent| now.duration_since(*sent) < self.retry);
        cache.requested.insert(node, now);
        drop(cache);
        self.jobs.push(MetaJob::LookupNode(node));
        None
    }

    /// Keeps the addresses that `config` carries. Its entry may still be taken back, but the
    /// address stays right: it is in a record that range 0 has committed, and range 0 never
    /// changes the address of an id or gives it to another ([`registration_effect`]).
    // D-NNN: a configuration carries its voters' addresses.
    pub(crate) fn read(&self, config: &Configuration) {
        if config.addresses.is_empty() {
            return;
        }
        let mut cache = crate::server::lock(&self.cache);
        for (&node, address) in &config.addresses {
            if let Some(address) = parse_address(address) {
                cache.learn(node, address);
            }
        }
    }

    /// The address of `node` that this node has been told, in the form that a configuration
    /// carries it in. One that only this node's own configuration file names is not among
    /// them: nobody else has agreed to it.
    // D-NNN: a configuration carries its voters' addresses.
    pub(crate) fn told(&self, node: ServerId) -> Option<Bytes> {
        let cache = crate::server::lock(&self.cache);
        let address = cache.known.get(&node)?;
        Some(Bytes::from(address.to_string()))
    }
}

impl Addresses {
    fn learn(&mut self, node: ServerId, address: SocketAddr) {
        // An answer may arrive after the next lookup interval. The root
        // preserves the address for this id across removal and re-registration.
        self.requested.remove(&node);
        self.known.entry(node).or_insert(address);
    }
}

impl RootAnswers {
    pub(crate) fn learn(&self, node: ServerId, address: SocketAddr) {
        crate::server::lock(&self.cache).learn(node, address);
    }
}

/// A node's address remains usable while its replicas are draining.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct NodeRecord {
    /// The socket serving the node.
    pub address: SocketAddr,
    /// Whether the operator requested removal.
    pub draining: bool,
}

impl NodeRecord {
    /// Active records have the bootstrap format used since D-096.
    #[must_use]
    pub fn encode(self) -> Bytes {
        if self.draining {
            Bytes::from(format!("draining {}", self.address))
        } else {
            Bytes::from(self.address.to_string())
        }
    }

    /// Read a record stored in range 0 or returned by a root lookup.
    ///
    /// # Errors
    ///
    /// An invalid stored address or record.
    pub fn decode(bytes: &[u8]) -> io::Result<Self> {
        let draining_address = bytes.strip_prefix(b"draining ");
        let address = parse_address(draining_address.unwrap_or(bytes))
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "invalid node record"))?;
        Ok(Self {
            address,
            draining: draining_address.is_some(),
        })
    }
}

fn parse_address(bytes: &[u8]) -> Option<SocketAddr> {
    std::str::from_utf8(bytes).ok()?.parse().ok()
}

async fn address_in_use<E: Environment>(
    engine: &Engine<E>,
    snapshot: &Snapshot<E>,
    address: SocketAddr,
) -> io::Result<bool> {
    let span = system::node_span();
    for (_, value) in engine
        .scan(&span.start[..]..&span.end[..], snapshot)
        .await?
    {
        if NodeRecord::decode(&value)?.address == address {
            return Ok(true);
        }
    }
    Ok(false)
}

async fn registration_effect<E: Environment>(
    engine: &Engine<E>,
    node: ServerId,
    requested: NodeRecord,
) -> io::Result<ApplyEffect> {
    let version = engine.snapshot();
    let key = system::node_key(node);
    let prior = engine
        .get_at(&key, &version)
        .await?
        .as_deref()
        .map(NodeRecord::decode)
        .transpose()?;
    match prior {
        Some(held) if held == requested => return Ok(ApplyEffect::None),
        Some(held) if held.address != requested.address => return Ok(ApplyEffect::Refused),
        None if requested.draining => return Ok(ApplyEffect::Refused),
        _ => {}
    }
    // Ranges 0 and 1 have the same fixed voters, stored at bootstrap.
    let bootstrap = meta::meta_descriptor(engine, &version)
        .await?
        .ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidData, "missing bootstrap descriptor")
        })?;
    if bootstrap.voters.contains(&node)
        || (prior.is_none() && address_in_use(engine, &version, requested.address).await?)
    {
        return Ok(ApplyEffect::Refused);
    }
    Ok(ApplyEffect::Took)
}

/// Apply a registration with its log index. A successful retry returns the
/// existing record. A refusal advances the index and returns an empty value.
pub(crate) async fn apply<E: Environment>(
    store: &RaftStore<E>,
    index: Index,
    node: ServerId,
    address: &[u8],
    draining: bool,
) -> io::Result<(ApplyEffect, Option<Bytes>)> {
    let mut batch = WriteBatch::new();
    let mut reply = None;
    let effect = if let Some(address) = parse_address(address) {
        let desired = NodeRecord { address, draining };
        let effect = registration_effect(store.engine(), node, desired).await?;
        if effect != ApplyEffect::Refused {
            let bytes = desired.encode();
            if effect == ApplyEffect::Took {
                batch.put(system::node_key(node), bytes.clone());
            }
            reply = Some(bytes);
        }
        effect
    } else {
        ApplyEffect::Refused
    };
    store.apply(index, batch).await?;
    Ok((effect, reply))
}

#[cfg(test)]
mod tests {
    use ananke_env::Clock;
    use ananke_env::sim::{Sim, SimConfig};

    use super::*;

    const LEADER: ServerId = ServerId(4);
    const RETRY: Duration = Duration::from_millis(50);

    fn address(host: u8) -> SocketAddr {
        SocketAddr::from(([10, 0, 0, host], 7000))
    }

    /// The configured address first, then the one range 0 registered. A node with neither
    /// has no route, and that miss asks range 0, once an interval however many senders ask
    /// (SHARD.md §2, Q8; D-159).
    // D-180: one rule for every send that needs a route.
    #[test]
    fn a_route_is_the_configured_address_then_the_registered_one() {
        let mut sim = Sim::new(SimConfig::new(3));
        let node = sim.add_node();
        let env = sim.env(node);
        let now = || env.clock().now();
        let jobs = Queue::new();
        let asked =
            || jobs.count(|job| matches!(job, MetaJob::LookupNode(node) if *node == LEADER));
        let (lookup, answers) = PeerLookup::new(jobs.clone(), RETRY);
        let nothing = BTreeMap::new();
        let configured = BTreeMap::from([(LEADER, address(4))]);

        assert_eq!(
            route(&configured, Some(&lookup), LEADER, now()),
            Some(address(4))
        );
        assert_eq!(asked(), 0, "a configured address asks range 0 nothing");

        assert_eq!(route(&nothing, Some(&lookup), LEADER, now()), None);
        assert_eq!(route(&nothing, Some(&lookup), LEADER, now()), None);
        assert_eq!(asked(), 1, "one lookup an interval");
        sim.run_for(RETRY);
        assert_eq!(route(&nothing, Some(&lookup), LEADER, now()), None);
        assert_eq!(asked(), 2, "and another once it has passed");

        answers.learn(LEADER, address(9));
        assert_eq!(
            route(&nothing, Some(&lookup), LEADER, now()),
            Some(address(9))
        );
        assert_eq!(
            route(&configured, Some(&lookup), LEADER, now()),
            Some(address(4)),
            "configuration comes first"
        );
        assert_eq!(asked(), 2, "a node with a route asks nothing");
        assert_eq!(route(&nothing, None, LEADER, now()), None);
    }

    /// A configuration's addresses are routes from the moment the node reads it, and nothing
    /// is asked of range 0 for them. What the node was told it can put into a configuration,
    /// by range 0 or by another configuration, and not what only its own file names. An
    /// address that does not parse is no route, and the node asks as before.
    // D-NNN: a configuration carries its voters' addresses.
    #[test]
    fn a_configurations_addresses_are_routes_without_range_0() {
        let mut sim = Sim::new(SimConfig::new(3));
        let node = sim.add_node();
        let env = sim.env(node);
        let jobs = Queue::new();
        let (lookup, answers) = PeerLookup::new(jobs.clone(), RETRY);
        let nothing = BTreeMap::new();
        let to = |server, configured: &BTreeMap<_, _>| {
            route(configured, Some(&lookup), server, env.clock().now())
        };
        let bytes = |host: u8| Bytes::from(address(host).to_string());
        let mut config = Configuration::of(&[ServerId(1), LEADER, ServerId(5)]);
        lookup.read(&config);
        config.addresses = BTreeMap::from([
            (LEADER, bytes(4)),
            (ServerId(5), Bytes::from_static(b"nowhere")),
        ]);
        lookup.read(&config);

        assert_eq!(to(LEADER, &nothing), Some(address(4)));
        assert_eq!(
            jobs.count(|_| true),
            0,
            "a carried address asks range 0 nothing"
        );
        assert_eq!(to(ServerId(5), &nothing), None);
        assert_eq!(
            jobs.count(|_| true),
            1,
            "one that does not parse is looked up"
        );
        answers.learn(ServerId(5), address(5));
        let own = BTreeMap::from([(ServerId(6), address(6))]);
        assert_eq!(to(ServerId(6), &own), Some(address(6)));
        assert_eq!(
            [4, 5, 6].map(|n| lookup.told(ServerId(n))),
            [Some(bytes(4)), Some(bytes(5)), None]
        );
    }
}
