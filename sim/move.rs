//! Directed replica moves on a compacted range (SHARD.md §10).

use std::time::Duration;

use ananke_env::sim::{SimConfig, TraceRecord};
use ananke_env::{Instant, RangeRemovedCause, RebalancePhase, TraceEvent};
use ananke_raft::apply::{Command, Outcome};
use ananke_raft::client::Reply;
use ananke_shard::descriptor::RangeDescriptor;
use ananke_shard::invariants::{Fold, folded};
use ananke_shard::range_variant::RangeVariants;
use bytes::Bytes;

use crate::raft::{leader_of_range, server_addr};
use crate::ranges::fixture::{Cluster, MoveResult, add, config, start, start_move};
use crate::ranges::{FIRST_RANGE, META_RANGE, ROOT_RANGE};

const SOURCE: u64 = 3;
const DESTINATION: u64 = 4;
const MAX_CRASH_DELAY: Duration = Duration::from_millis(5);

/// A fault on the move scenario's own stream.
#[derive(Clone, Copy, Debug)]
pub enum Fault {
    /// Observe the outgoing replica's collection at these intervals and
    /// crash it on the first observation. The interval is at most five ms.
    CrashCollecting {
        /// How often the crash watch samples the removal trace.
        interval: Duration,
    },
}

impl Fault {
    fn collecting(seed: u64) -> Self {
        let mut draw = moirae_sched::stream(seed, "collect-crash");
        Self::CrashCollecting {
            interval: Duration::from_micros(250 + draw.below(4751)),
        }
    }
}

/// Shape (c)'s observed times and the records that establish the verdict.
pub struct CollectionCrash {
    /// The scenario seed.
    pub seed: u64,
    /// When node 3 traced the deletion.
    pub removed: Option<Instant>,
    /// When the arm crashed node 3.
    pub crashed: Option<Instant>,
    /// All five participants, including the operator, from the initial start.
    pub records: Vec<TraceRecord>,
}

impl CollectionCrash {
    /// Every run must hit the crash window on a removal with committed evidence.
    ///
    /// # Errors
    ///
    /// The missing event, an out-of-window crash or the collection proof violation.
    pub fn shape(&self) -> Result<(), String> {
        let (Some(removal_time), Some(crash_time)) = (self.removed, self.crashed) else {
            return Err(format!(
                "seed {}: the collection crash did not fire",
                self.seed
            ));
        };
        let elapsed = crash_time
            .checked_duration_since(removal_time)
            .ok_or_else(|| format!("seed {}: crash preceded collection", self.seed))?;
        if elapsed > MAX_CRASH_DELAY {
            return Err(format!(
                "seed {}: the crash followed collection by {elapsed:?}",
                self.seed
            ));
        }
        let removed = self
            .records
            .iter()
            .position(|r| {
                r.node.is_some_and(|id| u64::from(id.get()) == SOURCE)
                    && matches!(
                        r.event,
                        TraceEvent::RangeRemoved {
                            range: FIRST_RANGE,
                            cause: RangeRemovedCause::Collected,
                            ..
                        }
                    )
            })
            .ok_or_else(|| format!("seed {}: no removal of X on node 3", self.seed))?;
        let after = &self.records[removed + 1..];
        let crash = after.iter().position(|r| matches!(r.event, TraceEvent::NodeCrashed { node } if u64::from(node.get()) == SOURCE))
            .ok_or_else(|| format!("seed {}: no crash of the removed voter", self.seed))?;
        if self.records[removed].at != removal_time || after[crash].at != crash_time {
            return Err(format!(
                "seed {}: recorded fault times disagree with its trace",
                self.seed
            ));
        }
        if after[..crash].iter().any(|r| {
            matches!(
                &r.event,
                TraceEvent::RaftApply {
                    server: SOURCE,
                    key: Some(_),
                    effect: ananke_env::ApplyEffect::Applied,
                    ..
                }
            )
        }) {
            return Err(format!(
                "seed {}: node 3 applied a user request in the crash window",
                self.seed
            ));
        }
        if !after[crash + 1..].iter().any(|r| {
            r.node.is_some_and(|id| u64::from(id.get()) == SOURCE)
                && matches!(r.event, TraceEvent::RangesRestated { .. })
        }) {
            return Err(format!(
                "seed {}: the victim did not restart after the observed crash",
                self.seed
            ));
        }
        folded(&self.records).verdict_of(Fold::RemovalProof)
    }

    /// Check 21, asked separately so the unsynced variant has to fail this fold.
    ///
    /// # Errors
    ///
    /// The removed replica was recovered before any new creation.
    pub fn durability(&self) -> Result<(), String> {
        folded(&self.records).verdict_of(Fold::RemovalDurability)
    }
}

/// Move X from 3 to 4, crash 3 at its collection, and restart it. Isolate
/// 3 during the move so its descriptor stays a generation behind C_new.
/// All user writes finish before the move and its collection.
///
/// # Panics
///
/// A live directed-cluster setup could not place the move or compact X.
#[must_use]
pub fn crash_collecting(seed: u64, variants: RangeVariants) -> CollectionCrash {
    let mut simulation = SimConfig::new(seed);
    simulation.fs.latency_min = Duration::from_micros(100);
    simulation.fs.latency_max = Duration::from_millis(2);
    let mut cluster = Cluster::with_sim(
        simulation,
        (1..=4).map(|id| {
            let mut cfg = config(id);
            cfg.raft.snapshot_threshold = 4;
            cfg.range_variants = variants;
            cfg
        }),
    );
    assert_eq!(
        cluster.call(ROOT_RANGE, add(DESTINATION, server_addr(DESTINATION))),
        Reply::Outcome(Outcome::Value(Some(Bytes::from(
            server_addr(DESTINATION).to_string()
        ))))
    );
    for range in [ROOT_RANGE, META_RANGE, FIRST_RANGE] {
        if leader_of_range(&cluster.sim, range) == SOURCE {
            assert_eq!(
                cluster.call(range, Command::Transfer { to: 1 }),
                Reply::Outcome(Outcome::Done)
            );
            cluster.sim.run_for(Duration::from_secs(1));
            assert_ne!(leader_of_range(&cluster.sim, range), SOURCE);
        }
    }
    let key = Bytes::from_static(b"k0");
    cluster.write_first_range(&key, 8);
    let lead = leader_of_range(&cluster.sim, FIRST_RANGE);
    assert!(cluster.sim.trace().iter().any(|r| matches!(r.event,
        TraceEvent::RaftCompacted {server, range: FIRST_RANGE, through} if server == lead && through > 0)));
    let Reply::Outcome(Outcome::Value(Some(bytes))) =
        cluster.call(META_RANGE, Command::Lookup { key })
    else {
        panic!("seed {seed}: no initial descriptor for X");
    };
    let initial = RangeDescriptor::decode(bytes).expect("a range descriptor");
    let (victim, cfg) = cluster.nodes[SOURCE as usize - 1].clone();
    cluster.isolate(victim);
    let attempt = start_move(&mut cluster, initial, SOURCE, DESTINATION);
    cluster.sim.run_for(Duration::from_secs(3));
    assert_eq!(
        *attempt.lock().unwrap(),
        Some(MoveResult::Finished(RebalancePhase::Done)),
        "seed {seed}"
    );
    cluster.sim.heal();

    let Fault::CrashCollecting { interval } = Fault::collecting(seed);
    let mut cursor = cluster.sim.trace_len();
    let mut removed = None;
    let mut crashed = None;
    let end = cluster
        .sim
        .now()
        .checked_add(Duration::from_secs(8))
        .expect("short watch");
    while cluster.sim.now() < end {
        cluster.sim.run_for(interval);
        let fresh = cluster.sim.trace_from(cursor);
        cursor += fresh.len();
        if let Some(record) = fresh.iter().find(|r| {
            r.node == Some(victim)
                && matches!(
                    r.event,
                    TraceEvent::RangeRemoved {
                        range: FIRST_RANGE,
                        cause: RangeRemovedCause::Collected,
                        ..
                    }
                )
        }) {
            removed = Some(record.at);
            crashed = Some(cluster.sim.now());
            cluster.sim.crash(victim);
            cluster.sim.restart(victim);
            start(&cluster.sim, victim, cfg);
            cluster.sim.run_for(Duration::from_secs(1));
            break;
        }
    }
    CollectionCrash {
        seed,
        removed,
        crashed,
        records: cluster.sim.trace(),
    }
}
