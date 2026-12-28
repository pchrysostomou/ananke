//! Range 0's operator records (SHARD.md §§2 and 7, D-159).

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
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
/// this node has looked it up (SHARD.md §2, Q8; §7; D-159, D-223).
/// `None` is a node with no route to `to`, and that miss asks for the lookup.
///
/// The four senders that need a route ask here, so none can disagree with another about
/// whether there is one: the `raft` task's frames, its answers, which go back to the sender
/// of their request only where there is none (§5; D-180, D-230), the `snapshot` task, whose
/// answers do the same, and the `meta` task, which asks a range's voters whether the range
/// dropped a replica of this node (§7; D-166).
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
    /// The servers that every node knows from the start: the bootstrap nodes.
    // D-223: a configuration carries its voters' addresses.
    known_to_all: Arc<BTreeSet<ServerId>>,
    /// The servers that this node's own configuration file names.
    // D-223
    in_the_file: Arc<BTreeSet<ServerId>>,
}

/// What a leader asks range 0 before a server joins a range: whether there is a record of the
/// server. Each change asks for itself, after it was accepted, so an answer that was given
/// before a registration never stands for the time after it.
// D-223: a configuration carries its voters' addresses.
#[derive(Debug, Default)]
pub(crate) struct Question {
    /// When it was asked last.
    asked: Option<Instant>,
    /// Range 0 has answered that it has no record.
    no_record: Arc<AtomicBool>,
}

/// The questions about joining servers that the `meta` task has asked range 0, by the number
/// that each went out under. A repeat goes out under the question's own number. So a question is
/// one entry for as long as its change waits, and range 0 may have no leader for a day.
// D-223: a configuration carries its voters' addresses.
#[derive(Debug, Default)]
pub(crate) struct Joining {
    asked: BTreeMap<u64, (ServerId, Weak<AtomicBool>)>,
}

impl Joining {
    /// The number for the question about `node` whose asker waits with `no_record`: the one it
    /// has, and otherwise `next`'s. The questions that nobody waits for any more are dropped.
    pub(crate) fn number(
        &mut self,
        node: ServerId,
        no_record: &Arc<AtomicBool>,
        next: impl FnOnce() -> u64,
    ) -> u64 {
        self.asked.retain(|_, (_, asker)| asker.strong_count() > 0);
        let asker = Arc::downgrade(no_record);
        let mut asked = self.asked.iter();
        if let Some((number, _)) = asked.find(|(_, (_, other))| other.ptr_eq(&asker)) {
            return *number;
        }
        let number = next();
        self.asked.insert(number, (node, asker));
        number
    }

    /// Whom question `number` is about, and what its asker waits with.
    pub(crate) fn about(&self, number: u64) -> Option<&(ServerId, Weak<AtomicBool>)> {
        self.asked.get(&number)
    }
}

/// The half of [`PeerLookup`] that writes the cache: the `meta` task's, for range 0's
/// answers to its lookups. There is one, and it is not `Clone`. What else teaches the node
/// an address is a range's configuration, and a leader put it there from an answer of this
/// kind (D-223). So every address in the cache is one that range 0 registered. The sender
/// of a request teaches it none, although the answer may go back to that sender's address
/// (SHARD.md §5; D-180, D-230).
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
        let lookup = Self {
            cache,
            jobs,
            retry,
            known_to_all: Arc::default(),
            in_the_file: Arc::default(),
        };
        (lookup, answers)
    }

    /// The same, told which servers every node knows and which ones this node's file names.
    // D-223: a configuration carries its voters' addresses.
    pub(crate) fn naming(
        mut self,
        known_to_all: impl IntoIterator<Item = ServerId>,
        in_the_file: impl IntoIterator<Item = ServerId>,
    ) -> Self {
        self.known_to_all = Arc::new(known_to_all.into_iter().collect());
        self.in_the_file = Arc::new(in_the_file.into_iter().collect());
        self
    }

    /// Where `node` is, which joins a range that this node leads, in the form that a
    /// configuration carries it in. `Some(None)` is a node whose address no configuration has
    /// to carry: every node knows it from the start, or range 0 has no record of it. `None`
    /// is no answer yet, and it has range 0 asked, again where an answer stays away.
    ///
    /// An address in this node's own file is no answer: the other voters' files may lack it,
    /// and a wrong one must not become every node's. A node that the file does not name is
    /// asked for by the first frame to it ([`route`]), so it is not asked for here.
    // D-223: a configuration carries its voters' addresses.
    pub(crate) fn joining(
        &self,
        node: ServerId,
        question: &mut Question,
        now: Instant,
    ) -> Option<Option<Bytes>> {
        if self.known_to_all.contains(&node) {
            return Some(None);
        }
        if let Some(address) = self.told(node) {
            return Some(Some(address));
        }
        if question.no_record.load(Ordering::Relaxed) {
            return Some(None);
        }
        let waits = |asked| now.duration_since(asked) < self.retry;
        if self.in_the_file.contains(&node) && !question.asked.is_some_and(waits) {
            question.asked = Some(now);
            self.jobs.push(MetaJob::LookupJoining {
                node,
                no_record: question.no_record.clone(),
            });
        }
        None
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
    // D-223: a configuration carries its voters' addresses.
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
    // D-223: a configuration carries its voters' addresses.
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
    /// How many commands have changed the record: 1 for a node that was added once. A command names
    /// the count that it was made for, so an old copy of one changes nothing any more.
    // D-NNN
    pub changes: u64,
}

impl NodeRecord {
    /// Active records have the bootstrap format used since D-096. The count stands behind the address
    /// where it is not 1. A record from before the count has none ([`Self::decode`]).
    #[must_use]
    pub fn encode(self) -> Bytes {
        let mark = if self.draining { "draining " } else { "" };
        let count = match self.changes {
            1 => String::new(),
            count => format!(" {count}"),
        };
        Bytes::from(format!("{mark}{}{count}", self.address))
    }

    /// Read a record stored in range 0 or returned by a root lookup. One from before the count was
    /// changed once at least, and twice where the node is to go: it was added before it was removed.
    ///
    /// # Errors
    ///
    /// An invalid stored address or record.
    pub fn decode(bytes: &[u8]) -> io::Result<Self> {
        let marked = bytes.strip_prefix(b"draining ");
        let mut parts = marked.unwrap_or(bytes).splitn(2, |byte| *byte == b' ');
        let address = parts.next().and_then(parse_address);
        // D-NNN
        let changes = parts
            .next()
            .map_or(Some(1 + u64::from(marked.is_some())), |count| {
                let count: u64 = std::str::from_utf8(count).ok()?.parse().ok()?;
                (count > 1).then_some(count)
            });
        let (Some(address), Some(changes)) = (address, changes) else {
            let invalid = io::Error::new(io::ErrorKind::InvalidData, "invalid node record");
            return Err(invalid);
        };
        Ok(Self {
            address,
            draining: marked.is_some(),
            changes,
        })
    }

    /// The address and nothing else, as a leader of range 0 tells it that can confirm no read. It is
    /// right however old the record is, since range 0 never changes the address of an id and never
    /// gives it to another ([`registration_effect`]). Whether the node is to go can have changed since,
    /// so these bytes do not say it.
    // D-NNN
    pub(crate) fn address_alone(self) -> Bytes {
        Bytes::from(self.address.to_string())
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

/// What a registration does to the record of `node`, and the record after it: none where the command
/// is refused.
///
/// A record that is what the command asks for is the answer, since an operator repeats a command until
/// it is answered. Any other change is made only for the record that the command names by its count
/// (`replaces`, [`NodeRecord::changes`]). The network can hold a copy of an `AddNode` until after a
/// later `RemoveNode`, and one of that until after the next `AddNode`. The leader that proposed the
/// command drops its copy (`Replica::proposed`, server.rs), and the next leader proposes it anew.
// D-NNN: the count.
async fn registration_effect<E: Environment>(
    engine: &Engine<E>,
    node: ServerId,
    address: SocketAddr,
    draining: bool,
    replaces: Option<u64>,
) -> io::Result<(ApplyEffect, Option<NodeRecord>)> {
    const REFUSED: (ApplyEffect, Option<NodeRecord>) = (ApplyEffect::Refused, None);
    let version = engine.snapshot();
    let key = system::node_key(node);
    let prior = engine
        .get_at(&key, &version)
        .await?
        .as_deref()
        .map(NodeRecord::decode)
        .transpose()?;
    match prior {
        Some(held) if held.address != address => return Ok(REFUSED),
        Some(held) if held.draining == draining => return Ok((ApplyEffect::None, prior)),
        None if draining => return Ok(REFUSED),
        _ => {}
    }
    let changes = prior.map_or(0, |held| held.changes);
    if replaces.map_or(changes > 1, |count| count != changes) {
        return Ok(REFUSED);
    }
    // Ranges 0 and 1 have the same fixed voters, stored at bootstrap.
    let bootstrap = meta::meta_descriptor(engine, &version)
        .await?
        .ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidData, "missing bootstrap descriptor")
        })?;
    if bootstrap.voters.contains(&node)
        || (prior.is_none() && address_in_use(engine, &version, address).await?)
    {
        return Ok(REFUSED);
    }
    let record = NodeRecord {
        address,
        draining,
        changes: changes + 1,
    };
    Ok((ApplyEffect::Took, Some(record)))
}

/// Apply a registration with its log index. A successful retry returns the
/// existing record. A refusal advances the index and returns an empty value.
pub(crate) async fn apply<E: Environment>(
    store: &RaftStore<E>,
    index: Index,
    node: ServerId,
    address: &[u8],
    draining: bool,
    replaces: Option<u64>,
) -> io::Result<(ApplyEffect, Option<Bytes>)> {
    let mut batch = WriteBatch::new();
    let (effect, record) = match parse_address(address) {
        Some(address) => {
            registration_effect(store.engine(), node, address, draining, replaces).await?
        }
        None => (ApplyEffect::Refused, None),
    };
    let reply = record.map(NodeRecord::encode);
    if let (ApplyEffect::Took, Some(bytes)) = (effect, &reply) {
        batch.put(system::node_key(node), bytes.clone());
    }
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

    /// The count of a record stands behind its address where it is not 1. A record from before the count
    /// is one with 1, and bytes with a count that no record has are none.
    // D-NNN
    #[test]
    fn a_record_carries_its_count_and_one_from_before_it_has_the_least_that_it_can_have() {
        for (bytes, draining, changes) in [
            ("10.0.0.4:7000", false, 1),
            ("draining 10.0.0.4:7000 2", true, 2),
            ("10.0.0.4:7000 3", false, 3),
        ] {
            let record = NodeRecord {
                address: address(4),
                draining,
                changes,
            };
            assert_eq!(NodeRecord::decode(bytes.as_bytes()).unwrap(), record);
            assert_eq!(record.encode(), bytes);
            assert_eq!(record.address_alone(), "10.0.0.4:7000");
        }
        // What a build from before the count wrote of a node that was added and then removed. With 1 an
        // `AddNode` without a count would undo the removal.
        let before = NodeRecord::decode(b"draining 10.0.0.4:7000").unwrap();
        assert_eq!((before.draining, before.changes), (true, 2));
        for bytes in ["", "10.0.0.4:7000 ", "10.0.0.4:7000 1", "10.0.0.4:7000 x"] {
            assert!(NodeRecord::decode(bytes.as_bytes()).is_err(), "{bytes:?}");
        }
    }

    /// A configuration's addresses are routes from the moment the node reads it, and nothing
    /// is asked of range 0 for them. What the node was told it can put into a configuration,
    /// by range 0 or by another configuration, and not what only its own file names. An
    /// address that does not parse is no route, and the node asks as before.
    // D-223: a configuration carries its voters' addresses.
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

    /// A leader asks range 0 about a joining server that its own file names, whatever address
    /// the file has. The answer that there is no record is one, for the change that asked and
    /// for no later one. A bootstrap node needs no address, and a server that the file does not
    /// name is left to the first frame to it.
    // D-223: a configuration carries its voters' addresses.
    #[test]
    fn a_leader_asks_range_0_about_a_joining_server_that_its_own_file_names() {
        let mut sim = Sim::new(SimConfig::new(3));
        let node = sim.add_node();
        let env = sim.env(node);
        let jobs = Queue::new();
        let (lookup, answers) = PeerLookup::new(jobs.clone(), RETRY);
        let lookup = lookup.naming([ServerId(1)], [ServerId(1), LEADER]);
        let asked = || {
            jobs.count(|job| matches!(job, MetaJob::LookupJoining { node, .. } if *node == LEADER))
        };
        let now = env.clock().now();
        let mut first = Question::default();
        assert_eq!(lookup.joining(ServerId(1), &mut first, now), Some(None));
        assert_eq!(lookup.joining(ServerId(5), &mut first, now), None);
        assert_eq!(jobs.count(|_| true), 0);
        assert_eq!(lookup.joining(LEADER, &mut first, now), None);
        assert_eq!(lookup.joining(LEADER, &mut first, now), None);
        assert_eq!(asked(), 1, "a question under way is not asked again");
        assert_eq!(lookup.joining(LEADER, &mut first, now + RETRY), None);
        assert_eq!(asked(), 2, "one without an answer is");
        first.no_record.store(true, Ordering::Relaxed);
        assert_eq!(lookup.joining(LEADER, &mut first, now), Some(None));
        let mut second = Question::default();
        assert_eq!(lookup.joining(LEADER, &mut second, now), None);
        assert_eq!(asked(), 3, "the next change asks for itself");
        answers.learn(LEADER, address(4));
        let registered = Some(Some(Bytes::from(address(4).to_string())));
        assert_eq!(lookup.joining(LEADER, &mut second, now), registered);
    }

    /// A question that waits for range 0 is one entry under one number, however often it is
    /// repeated. The next change asks about the same server under a number of its own, and a
    /// question whose change has gone is dropped.
    // D-223: a configuration carries its voters' addresses.
    #[test]
    fn a_question_that_waits_is_one_entry_however_often_it_is_repeated() {
        let mut joining = Joining::default();
        let [first, second]: [Arc<AtomicBool>; 2] = Default::default();
        let mut last = 0;
        let mut ask = |joining: &mut Joining, asker: &Arc<AtomicBool>| {
            joining.number(LEADER, asker, || {
                last += 1;
                last
            })
        };
        for _ in 0..1000 {
            assert_eq!(ask(&mut joining, &first), 1);
        }
        assert_eq!(joining.asked.len(), 1);
        assert_eq!(ask(&mut joining, &second), 2);
        assert_eq!(ask(&mut joining, &first), 1);
        assert_eq!(joining.asked.len(), 2);
        drop(first);
        assert_eq!(ask(&mut joining, &second), 2);
        assert_eq!(joining.asked.len(), 1);
        assert!(joining.about(1).is_none(), "its change has gone");
        assert_eq!(joining.about(2).map(|(node, _)| *node), Some(LEADER));
    }
}
