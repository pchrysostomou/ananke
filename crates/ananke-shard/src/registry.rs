//! Range 0's operator records (SHARD.md §§2 and 7, D-159).

use std::collections::BTreeMap;
use std::io;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::{ApplyEffect, Environment, Instant};
use ananke_raft::queue::Queue;
use ananke_raft::store::RaftStore;
use ananke_raft::types::{Index, ServerId};
use ananke_storage::{Engine, Snapshot, WriteBatch};
use bytes::Bytes;

use crate::server::MetaJob;
use crate::{meta, system};

/// Raft frames and snapshot chunks share discoveries. A missing address
/// drops that send, as a lost packet would. The next replication attempt
/// uses the address learned from the root leader.
#[derive(Clone)]
pub(crate) struct PeerLookup {
    cache: Arc<Mutex<Addresses>>,
    jobs: Queue<MetaJob>,
    retry: Duration,
}

#[derive(Default)]
struct Addresses {
    known: BTreeMap<ServerId, SocketAddr>,
    requested: BTreeMap<ServerId, Instant>,
}

impl PeerLookup {
    pub(crate) fn new(jobs: Queue<MetaJob>, retry: Duration) -> Self {
        Self {
            cache: Arc::default(),
            jobs,
            retry,
        }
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

    pub(crate) fn learn(&self, node: ServerId, address: SocketAddr) {
        let mut cache = crate::server::lock(&self.cache);
        // An answer may arrive after the next lookup interval. The root
        // preserves the address for this id across removal and re-registration.
        cache.requested.remove(&node);
        cache.known.entry(node).or_insert(address);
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
