//! What a node is run with: [`Settings::server_config`] makes a [`ServerConfig`] from what the file of a
//! node says.
//!
//! The program calls it with a file's settings, and a sweep with its own, so that the simulator runs the
//! numbers that the program runs. It asks no clock, no disk and no network, and it takes no path for
//! granted. A sweep sets on the configuration that comes back what no file offers: the known-buggy variants,
//! other ranges, the instruments of a test.
//!
//! The numbers that an operator may change are [`Knob`]s. Each has bounds, and the reason for its default
//! stands with it. The numbers that nobody may change stand in [`Settings::server_config`] with theirs.

use std::fmt;
use std::net::SocketAddr;
use std::ops::RangeInclusive;
use std::path::PathBuf;

use ananke_raft::{RaftConfig, ServerId};
use ananke_shard::server::{Range, ServerConfig, bootstrap_is_three};
use ananke_shard::system::FIRST_USER_RANGE;
use ananke_shard::{NodeVariants, RangeId, RangeVariants};
use ananke_storage::EngineConfig;
use bytes::Bytes;

/// A number of the file: its key there, what holds where the file leaves it out, and its bounds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Knob {
    /// The key in the file.
    pub key: &'static str,
    /// What holds where the file leaves it out.
    pub default: u64,
    /// The smallest value that is taken.
    pub least: u64,
    /// The largest value that is taken.
    pub most: u64,
}

impl Knob {
    /// `value`, if it is within the bounds.
    ///
    /// # Errors
    ///
    /// The key and the bounds that `value` is out of.
    pub fn check(&self, value: u64) -> Result<u64, Refused> {
        if (self.least..=self.most).contains(&value) {
            return Ok(value);
        }
        Err(Refused {
            key: self.key,
            reason: format!("{value} is not between {} and {}", self.least, self.most),
        })
    }
}

/// The shortest time without a word from its leader after which a node asks for an election, in
/// milliseconds. The longest is twice as much.
///
/// A second, where the simulator has a tenth of one. All of a node runs on one thread, so while a full
/// memtable is made into a table nothing else runs, and every range that this node leads is silent. In the
/// simulator a step takes no time, so no run shows it. The price of a second is that a range is without a
/// leader for one to two seconds after its leader died.
pub const ELECTION_TIMEOUT_MS: Knob = Knob {
    key: "election_timeout_ms",
    default: 1_000,
    least: 100,
    most: 30_000,
};

/// How many entries the log of a range holds before it is cut.
///
/// A leader keeps what a node that is away lacks, up to four times as many. A node that comes back before
/// that gets these entries, and one that comes back later gets a copy of the whole range (D-301). While the
/// leader makes the copy it applies nothing, for no range. So this number says how long a node may be down
/// before its return costs copies: with 4,096 a range that takes 1,000 writes a second has them for sixteen
/// seconds, which is longer than a restart takes.
///
/// The entries are in memory, and a range that is written no more keeps those that it has. A larger number
/// would cost a node with many ranges more for that, and [`LOG_MIB`] bounds the large values.
pub const SNAPSHOT_THRESHOLD: Knob = Knob {
    key: "snapshot_threshold",
    default: 4_096,
    least: 16,
    most: 1 << 20,
};

/// How much the log of a range holds in memory before it is cut, in MiB, beside the entries of
/// [`SNAPSHOT_THRESHOLD`].
///
/// 8 MiB are the longest message with entries that a leader sends, 64 values of 128 KiB. With less, a node
/// that lacks one such message could need a copy. While a node is away, or gets its copy, the leader keeps
/// four times as much. The bound is for each range and not for the node: 1,000 ranges that all take large
/// values may hold 8 GiB, and four times that while a node is away.
// D-301: a bound on the bytes of the log.
pub const LOG_MIB: Knob = Knob {
    key: "log_mib",
    default: 8,
    least: 1,
    most: 1_024,
};

/// How much the memtable of the engine holds before it is written as a table, in MiB.
///
/// The table is made in memory in one step, and the node's one thread does nothing else meanwhile. At
/// 200 MB/s, an estimate, 4 MiB take 20 ms. The engine's own default of 64 MiB would take 0.3 s.
pub const MEMTABLE_MIB: Knob = Knob {
    key: "memtable_mib",
    default: 4,
    least: 1,
    most: 64,
};

/// How many MiB of messages wait at a node until its loop takes them.
///
/// What does not fit is thrown away, and its sender sends it again. 16 MiB is the largest message that the
/// network carries. A larger message than the inbox is still taken, but only while nothing else waits.
pub const INBOX_MIB: Knob = Knob {
    key: "inbox_mib",
    default: 16,
    least: 1,
    most: 1_024,
};

/// How many ranges a node takes a snapshot for at a time. The others wait.
///
/// D-075 gives no default on purpose, since a wrong one is not seen. Two lets a small range pass a large
/// one. It has not been measured on a real disk.
pub const SNAPSHOT_CAP: Knob = Knob {
    key: "snapshot_cap",
    default: 2,
    least: 1,
    most: 64,
};

/// The numbers that a node can have. The three highest bits of a client's number say which of a node's own
/// tasks asks, and the node's number stands below them.
pub const NODE_IDS: RangeInclusive<u64> = 1..=65_535;

/// The end of the one range that a new cluster starts with. Every key that a user may have is below it.
///
/// A range ends at a user's key and has no word for "no end". No byte of a text in UTF-8 is 0xff, so every
/// text is below this key, and only keys whose first byte is 0xff are not. The digest of a cluster's
/// configuration covers it, so a cluster that has been founded keeps it for good.
pub const END_OF_KEYS: &[u8] = &[0xff];

/// How many ticks the shortest election timeout has.
const ELECTION_TICKS: u64 = 10;

/// How many ticks the leader's guard watches a follower's clock for before it compares it.
const GUARD_TICKS: u64 = 40;

/// Why a [`ServerConfig`] cannot be made: the key of the file that is at fault, and what is wrong with it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Refused {
    /// The key in the file.
    pub key: &'static str,
    /// What is wrong with it.
    pub reason: String,
}

impl fmt::Display for Refused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.key, self.reason)
    }
}

impl std::error::Error for Refused {}

/// The part of the file that is the same on every node of a cluster.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Cluster {
    /// The nodes that are known from the start, each with the address that the others reach it by.
    pub nodes: Vec<(ServerId, SocketAddr)>,
    /// The three of them that found the cluster. They hold ranges 0 and 1 for good.
    pub bootstrap: Vec<ServerId>,
}

impl Cluster {
    /// The same cluster in the order of the nodes' numbers. The first state that a node writes and its
    /// digest name the nodes in the order in which they stand here, so two files that differ in the order
    /// alone would found two clusters.
    ///
    /// # Errors
    ///
    /// A node named twice, an address given twice, or not exactly three known nodes that found it.
    fn in_order(&self) -> Result<Self, Refused> {
        let nodes_are = |reason| Refused {
            key: "cluster.nodes",
            reason,
        };
        let bootstrap_is = |reason| Refused {
            key: "cluster.bootstrap",
            reason,
        };
        let Self {
            mut nodes,
            mut bootstrap,
        } = self.clone();
        nodes.sort_unstable();
        bootstrap.sort_unstable();
        for (at, (id, addr)) in nodes.iter().enumerate() {
            if !NODE_IDS.contains(&id.0) {
                return Err(nodes_are(not_a_node(id.0)));
            }
            for (other, same) in &nodes[..at] {
                if other == id {
                    return Err(nodes_are(format!("node {} stands there twice", id.0)));
                }
                if same == addr {
                    let (a, b) = (other.0, id.0);
                    return Err(nodes_are(format!("nodes {a} and {b} both have {addr}")));
                }
            }
        }
        bootstrap_is_three(&bootstrap).map_err(bootstrap_is)?;
        if let Some(id) = bootstrap
            .iter()
            .find(|id| nodes.iter().all(|(node, _)| node != *id))
        {
            let reason = format!("node {} has no address in cluster.nodes", id.0);
            return Err(bootstrap_is(reason));
        }
        Ok(Self { nodes, bootstrap })
    }
}

/// What the file of a node says. [`Settings::new`] gives each knob its default.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Settings {
    /// The number of this node.
    pub id: ServerId,
    /// The address that it listens on. The others reach it by [`Settings::address`].
    pub listen: SocketAddr,
    /// The directory that holds all that the node keeps. The engine has one of its own in it, since a node
    /// makes other directories beside its engine's: a new engine for a damaged one, and the marks of ranges
    /// that have left. They have to be on the same mount.
    pub data: PathBuf,
    /// What is the same on every node.
    pub cluster: Cluster,
    /// See [`ELECTION_TIMEOUT_MS`].
    pub election_timeout_ms: u64,
    /// See [`SNAPSHOT_THRESHOLD`].
    pub snapshot_threshold: u64,
    /// See [`LOG_MIB`].
    pub log_mib: u64,
    /// See [`MEMTABLE_MIB`].
    pub memtable_mib: u64,
    /// See [`INBOX_MIB`].
    pub inbox_mib: u64,
    /// See [`SNAPSHOT_CAP`].
    pub snapshot_cap: u64,
}

impl Settings {
    /// The settings of a node whose file gives only what has no default.
    #[must_use]
    pub fn new(id: ServerId, listen: SocketAddr, data: PathBuf, cluster: Cluster) -> Self {
        Self {
            id,
            listen,
            data,
            cluster,
            election_timeout_ms: ELECTION_TIMEOUT_MS.default,
            snapshot_threshold: SNAPSHOT_THRESHOLD.default,
            log_mib: LOG_MIB.default,
            memtable_mib: MEMTABLE_MIB.default,
            inbox_mib: INBOX_MIB.default,
            snapshot_cap: SNAPSHOT_CAP.default,
        }
    }

    /// The address by which the others know the node: the one that the cluster has for it, and where it listens if
    /// the cluster has none.
    // D-328
    #[must_use]
    pub fn address(&self) -> SocketAddr {
        let mut nodes = self.cluster.nodes.iter();
        let named = nodes.find(|(id, _)| *id == self.id);
        named.map_or(self.listen, |(_, address)| *address)
    }

    /// The directory of the node's engine.
    #[must_use]
    pub fn engine_dir(&self) -> PathBuf {
        self.data.join("engine")
    }

    /// The node's configuration.
    ///
    /// # Errors
    ///
    /// The first setting that is out of its bounds or does not fit the others.
    pub fn server_config(&self) -> Result<ServerConfig, Refused> {
        let Cluster { nodes, bootstrap } = self.cluster.in_order()?;
        if !NODE_IDS.contains(&self.id.0) {
            return Err(Refused {
                key: "id",
                reason: not_a_node(self.id.0),
            });
        }
        // It may listen on another address than the one that the others know it by, but not on theirs: that is the
        // file of another node.
        let listens = |(id, at): &&(ServerId, SocketAddr)| *id != self.id && *at == self.listen;
        if let Some((other, _)) = nodes.iter().find(listens) {
            return Err(Refused {
                key: "listen",
                reason: format!(
                    "{} is the address that cluster.nodes has for node {}, and this is node {}",
                    self.listen, other.0, self.id.0
                ),
            });
        }

        let tick_nanos =
            ELECTION_TIMEOUT_MS.check(self.election_timeout_ms)? * 1_000_000 / ELECTION_TICKS;
        let raft = RaftConfig {
            election_ticks: (ELECTION_TICKS, 2 * ELECTION_TICKS),
            heartbeat_ticks: 2,
            tick_nanos,
            // The lease ends a tick before the promise that it counts on. With less a leader could answer a
            // read from its lease while another one is elected (D-215). So it goes with the tick, and the file
            // does not offer the two apart.
            lease_margin_nanos: tick_nanos,
            // The guard compares the fastest answer of each window, and a window has as many heartbeats as in
            // the simulator, twenty. With its 400 ms there would be two.
            guard_window_nanos: GUARD_TICKS * tick_nanos,
            snapshot_threshold: SNAPSHOT_THRESHOLD.check(self.snapshot_threshold)?,
            log_bytes: LOG_MIB.check(self.log_mib)? << 20,
            // At each threshold a leader would copy all that its range holds, for nobody (D-301).
            copies_on_demand: true,
            // Batches, the drift bound, the chunk of a snapshot, and no variant.
            ..RaftConfig::default()
        };
        let mut engine = EngineConfig::new(self.engine_dir());
        engine.memtable_bytes = MEMTABLE_MIB.check(self.memtable_mib)? << 20;

        // Every field is named here, so a new one of the server's stops the build until it has a value.
        Ok(ServerConfig {
            id: self.id,
            listen: self.address(),
            servers: nodes,
            // One range over all keys. An operator's splits make the others.
            ranges: vec![Range {
                id: RangeId(FIRST_USER_RANGE),
                start: Bytes::new(),
                end: Bytes::from_static(END_OF_KEYS),
            }],
            bootstrap,
            raft,
            // The leader asks the others before each answer. A lease counts on a clock that goes on, and the
            // clock of a machine that sleeps or is paused stands still (D-296).
            lease_reads: false,
            engine,
            inbox_bytes: size(INBOX_MIB.check(self.inbox_mib)? << 20),
            snapshot_cap: size(SNAPSHOT_CAP.check(self.snapshot_cap)?),
            // Eight range ids at a time, and the next eight at two left: measured in the sweeps (D-099, D-113).
            id_block: 8,
            refill_at: 2,
            // The node refuses to merge ranges (D-261). A wait that is right for a real cluster has not been
            // measured.
            merge_wait: None,
            merge_without: None,
            // While so many reads of a range wait for their confirmation, the node refuses the next one
            // (D-295). In good order a read waits for two rounds at most (D-297), and 4,096 that wait 10 ms each
            // are 400,000 a second for one range. Where nobody confirms the leader, they are what it keeps: with
            // keys of 4 KiB, the longest that it stores, 16 MiB for each range. A read may name a longer key, and
            // then it is more. It is no knob, since nobody has measured yet where another number would be right.
            reads_outstanding: 4_096,
            // No known-buggy variant, in a node that a file describes.
            node: NodeVariants::correct(),
            range_variants: RangeVariants::correct(),
            // Ranges are moved by an operator alone.
            rebalance: None,
            trace_rounds: false,
            identity: None,
        })
    }
}

fn not_a_node(id: u64) -> String {
    let (least, most) = NODE_IDS.into_inner();
    format!("{id} is no node's number: they go from {least} to {most}")
}

/// A checked knob as a size: every `most` above fits 32 bits.
fn size(value: u64) -> usize {
    usize::try_from(value).expect("a knob's bounds fit a usize")
}

#[cfg(test)]
mod tests {
    use super::*;
    use ananke_shard::server::{founding, initial_state};
    use ananke_shard::system;

    /// Where a knob's value stands.
    type Field = fn(&mut Settings) -> &mut u64;

    fn addr(id: u64) -> SocketAddr {
        SocketAddr::from(([127, 0, 0, 1], 7_100 + u16::try_from(id).expect("small")))
    }

    /// Node `id` of a cluster whose files name the nodes in this order.
    fn node(id: u64, order: &[u64]) -> Settings {
        let cluster = Cluster {
            nodes: order.iter().map(|n| (ServerId(*n), addr(*n))).collect(),
            bootstrap: order.iter().copied().map(ServerId).collect(),
        };
        Settings::new(ServerId(id), addr(id), PathBuf::from("data"), cluster)
    }

    /// The numbers of the simulator hold together (`RaftConfig::default`), and those of the program are the
    /// same ones, stretched by its tick.
    #[test]
    fn the_program_stretches_the_simulators_times_and_keeps_their_proportions() {
        for ms in [ELECTION_TIMEOUT_MS.least, 1_000, ELECTION_TIMEOUT_MS.most] {
            let mut settings = node(1, &[1, 2, 3]);
            settings.election_timeout_ms = ms;
            let ours = settings.server_config().expect("a config").raft;
            let theirs = RaftConfig::default();
            assert_eq!(ours.tick_nanos * ours.election_ticks.0, ms * 1_000_000);
            assert_eq!(ours.election_ticks, theirs.election_ticks);
            assert_eq!(ours.heartbeat_ticks, theirs.heartbeat_ticks);
            for (mine, other) in [
                (ours.lease_margin_nanos, theirs.lease_margin_nanos),
                (ours.guard_window_nanos, theirs.guard_window_nanos),
                (ours.lease_span_nanos(), theirs.lease_span_nanos()),
            ] {
                let stretched = other * ours.tick_nanos / theirs.tick_nanos;
                assert_eq!(mine, stretched, "at an election timeout of {ms} ms");
            }
        }
    }

    /// The file `NODE` keeps it, so a node whose address has changed is still of its cluster.
    #[test]
    fn what_a_cluster_is_founded_with_has_no_address_in_it() {
        let of = |settings: &Settings| founding(&settings.server_config().expect("a config"));
        let first = of(&node(1, &[1, 2, 3]));
        for same in [node(2, &[1, 2, 3]), node(3, &[3, 1, 2])] {
            assert_eq!(of(&same), first, "{same:?}");
        }
        let mut moved = node(1, &[1, 2, 3]);
        for (id, at) in &mut moved.cluster.nodes {
            *at = addr(id.0 + 10);
        }
        moved.listen = addr(11);
        assert_eq!(of(&moved), first, "each has another address");
        let mut more = node(1, &[1, 2, 3]);
        more.cluster.nodes.push((ServerId(4), addr(4)));
        assert_eq!(of(&more), first, "a fourth node founds nothing");
        assert_ne!(of(&node(1, &[1, 2, 4])), first, "another three");
        let mut config = node(1, &[1, 2, 3]).server_config().expect("a config");
        config.ranges[0].end = Bytes::from_static(b"m");
        assert_ne!(founding(&config), first, "another range");
        config.ranges.clear();
        assert_ne!(founding(&config), first, "no range");
    }

    #[test]
    fn a_file_without_knobs_has_the_defaults() {
        let config = node(2, &[1, 2, 3]).server_config().expect("a config");
        assert_eq!((config.id, config.listen), (ServerId(2), addr(2)));
        assert_eq!(
            config.raft.election_ticks.0 * config.raft.tick_nanos,
            1_000_000_000
        );
        assert_eq!(config.raft.snapshot_threshold, 4_096);
        assert!(config.raft.copies_on_demand);
        assert_eq!(config.raft.log_bytes, 8 << 20);
        assert_eq!(config.engine.dir, PathBuf::from("data/engine"));
        assert_eq!(config.engine.memtable_bytes, 4 << 20);
        assert_eq!((config.inbox_bytes, config.snapshot_cap), (16 << 20, 2));
        assert_eq!(config.reads_outstanding, 4_096);
        // The sample promises that no read depends on the time of an election (D-296).
        assert!(!config.lease_reads);
        assert!(config.raft.variants == RaftConfig::default().variants);
        assert!(config.node == NodeVariants::correct());
        assert!(config.range_variants == RangeVariants::correct());
        assert_eq!(config.ranges.len(), 1);
        let keys = config.ranges[0].span();
        for key in ["", "a", "\u{10ffff}\u{10ffff}"] {
            let key = ananke_raft::apply::user_key(key.as_bytes());
            assert!(keys.contains(&key), "{key:?} is in no range");
        }
    }

    /// The nodes' files are written by hand. What the first three write into their stores must not depend on
    /// the order in which a file names them.
    #[test]
    fn the_order_of_the_nodes_in_a_file_changes_nothing_that_a_node_writes() {
        let first = |settings: &Settings| {
            let config = settings.server_config().expect("a config");
            let mut hosted = vec![Range::root(), Range::meta()];
            hosted.extend(config.ranges);
            let state = initial_state(&config.bootstrap, &config.servers, &hosted, &hosted);
            let spans: Vec<_> = hosted
                .iter()
                .map(|range| (range.id, range.span().start, range.span().end))
                .collect();
            let digest = system::digest(&config.bootstrap, &config.servers, &spans);
            (format!("{state:?}"), digest)
        };
        assert_eq!(first(&node(1, &[1, 2, 3])), first(&node(3, &[3, 1, 2])));
    }

    #[test]
    fn a_setting_that_cannot_be_right_is_refused_with_its_key() {
        let refused = |change: &dyn Fn(&mut Settings)| {
            let mut settings = node(1, &[1, 2, 3]);
            change(&mut settings);
            settings.server_config().expect_err("a refusal").key
        };
        assert_eq!(refused(&|s| s.id = ServerId(0)), "id");
        assert_eq!(refused(&|s| s.id = ServerId(65_536)), "id");
        assert_eq!(refused(&|s| s.listen = addr(2)), "listen");
        let nodes = "cluster.nodes";
        assert_eq!(refused(&|s| s.cluster.nodes[2].0 = ServerId(0)), nodes);
        assert_eq!(refused(&|s| s.cluster.nodes[2].0 = ServerId(2)), nodes);
        assert_eq!(refused(&|s| s.cluster.nodes[2].1 = addr(2)), nodes);
        let bootstrap = "cluster.bootstrap";
        assert_eq!(refused(&|s| s.cluster.bootstrap.truncate(2)), bootstrap);
        assert_eq!(
            refused(&|s| s.cluster.bootstrap[2] = ServerId(2)),
            bootstrap
        );
        assert_eq!(
            refused(&|s| s.cluster.bootstrap[2] = ServerId(4)),
            bootstrap
        );
        let set: [(Knob, Field); 6] = [
            (ELECTION_TIMEOUT_MS, |s| &mut s.election_timeout_ms),
            (SNAPSHOT_THRESHOLD, |s| &mut s.snapshot_threshold),
            (LOG_MIB, |s| &mut s.log_mib),
            (MEMTABLE_MIB, |s| &mut s.memtable_mib),
            (INBOX_MIB, |s| &mut s.inbox_mib),
            (SNAPSHOT_CAP, |s| &mut s.snapshot_cap),
        ];
        for (knob, of) in set {
            for value in [knob.least - 1, knob.most + 1] {
                assert_eq!(refused(&|s| *of(s) = value), knob.key);
            }
            for value in [knob.least, knob.default, knob.most] {
                let mut settings = node(1, &[1, 2, 3]);
                *of(&mut settings) = value;
                let taken = settings.server_config();
                assert!(taken.is_ok(), "{} refuses {value}", knob.key);
            }
        }
    }
}
