//! A cluster that has grown (SHARD.md §7 and §10; Q30, Q31): two empty nodes join the three that hold
//! everything, and the rebalancers move replicas to them and hand leaders over.
//!
//! Nodes 1 to 3 hold 58 user ranges and the two system ranges, as in the runs of [`super`]. The
//! driver registers nodes 4 and 5, which hold nothing. Then the rebalancers begin, with four moves at
//! once. 180 replicas and 60 leaders on five nodes are 36 and 12 for each. So 72 replicas have to
//! move, and 24 leaders. What else happens to the cluster meanwhile is the run's [`Shape`].
// PROPOSED(D-NNN)

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use ananke_env::sim::{SimConfig, TraceRecord};
use ananke_env::{Instant, RebalancePhase, TraceEvent};
use ananke_raft::core::Variants;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::server::RebalanceConfig;
use ananke_shard::variant::NodeVariants;

use super::changes::Changes;
use super::five::ALL;
use super::office::{Office, to_and_fro};
use super::{AWAY, Decision, Driver, EVERY, LOOK, capped, even, lead, rests, user_ranges};
use crate::r#move::checked;
use crate::ranges::fixture::{Cluster, start};
use crate::ranges::{SNAPSHOT_THRESHOLD, server_config_of};

/// How long after the nodes' start the rebalancers begin. Nodes 4 and 5 are registered by then.
pub const WAIT: Duration = Duration::from_secs(3);

/// How many moves may be under way at once: what the rebalancers here are given (Q30).
pub const AT_ONCE: usize = 4;

/// What happens to the cluster while its replicas move. A node that goes away is away for [`AWAY`],
/// but for the one of [`Shape::Destination`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Shape {
    /// Nothing.
    Calm,
    /// The leader of a range crashes as soon as it has taken a move of it. Nothing has gone out to
    /// the new server yet and nothing of the change is in a log, so the change goes with it. It is
    /// neither the node that leads range 0 nor the one that the replica goes to.
    Leader,
    /// The node that a replica goes to crashes while it is fed: it has made the replica, and does
    /// not hold the range's data yet. It does not lead range 0. How long it is away comes from the
    /// seed ([`away`]), so that the move is done after some runs' crash and given up after others'.
    Destination,
    /// The node that leads range 0 is cut off from the others with [`AT_ONCE`] moves in flight. It
    /// lives, and goes on as the rebalancer until it stands down. Another node takes over.
    Office,
    /// The node that leads range 0 crashes with [`AT_ONCE`] moves in flight, and is away for
    /// [`LONG`]. Nobody says how those moves end, and another node takes over.
    Crash,
    /// The same, but the node is back within half a second ([`away`]), and may lead range 0 again.
    Back,
}

impl Shape {
    /// Whether it strikes the node that leads range 0, with [`AT_ONCE`] moves in flight.
    const fn strikes_the_office(self) -> bool {
        matches!(self, Self::Office | Self::Crash | Self::Back)
    }

    /// Whether that node crashes.
    const fn crashes_the_office(self) -> bool {
        matches!(self, Self::Crash | Self::Back)
    }
}

/// How long the node of [`Shape::Crash`] is away: more than twice the bound on a move, so that what
/// it had in flight is over and the next rebalancer has long been at work before it is back.
pub const LONG: Duration = Duration::from_secs(10);

/// How long the node that the shape strikes is away. For [`Shape::Destination`] it is one of the 31
/// times from 0.5 s to 3.5 s that are 100 ms apart. A leader gives a change up once its new server
/// has been silent for 2 s (D-245), so the times go from well under that to well over it. Any 31
/// seeds in a row have each time once, and any five in a row have one of each side. For
/// [`Shape::Back`] it is one of the nine times from 0.1 s to 0.5 s that are 50 ms apart.
#[must_use]
pub fn away(seed: u64, shape: Shape) -> Duration {
    match shape {
        Shape::Destination => Duration::from_millis(500 + 100 * (seed % 31 * 7 % 31)),
        Shape::Crash => LONG,
        Shape::Back => Duration::from_millis(100 + 50 * (seed % 9)),
        _ => AWAY,
    }
}

/// The move that a run's [`Shape`] strikes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Struck {
    /// The node that went away.
    pub node: u64,
    /// The range that moves.
    pub range: u64,
    /// The node that its replica goes to.
    pub to: u64,
    /// When the node went away.
    pub at: Instant,
}

/// A move of a replica, as the rebalancer that asked for it traced it (`RebalanceMove`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Moved {
    /// The node whose rebalancer it is.
    pub by: u64,
    /// The range.
    pub range: u64,
    /// The node that the replica leaves.
    pub from: u64,
    /// The node that it goes to.
    pub to: u64,
    /// When the rebalancer asked for it first.
    pub began: Instant,
    /// When it said how the move ended, and how, if it has.
    pub ended: Option<(Instant, RebalancePhase)>,
}

/// One run.
#[derive(Clone, Debug)]
pub struct Grown {
    /// Its seed.
    pub seed: u64,
    /// Its shape.
    pub shape: Shape,
    /// The move that its shape struck. A calm run has none. Where the shape strikes the node that
    /// leads range 0, it is the last one that a leader took before.
    pub struck: Option<Struck>,
    /// Its trace.
    pub records: Vec<TraceRecord>,
    /// When the rebalancers began.
    pub began: Instant,
    /// From when on nothing is done to the cluster any more.
    pub calm: Instant,
}

/// The run of `seed`, which goes on for `afterwards` once nothing is done to it any more.
#[must_use]
pub fn run(seed: u64, shape: Shape, variants: RangeVariants, afterwards: Duration) -> Grown {
    let mut simulation = SimConfig::new(seed);
    simulation.fs.latency_min = Duration::from_micros(100);
    simulation.fs.latency_max = Duration::from_millis(2);
    let configs = (1..=ALL).map(|id| {
        let (raft, node) = (Variants::correct(), NodeVariants::correct());
        let ranges = user_ranges();
        let mut config = server_config_of(id, raft, node, variants, ranges, SNAPSHOT_THRESHOLD);
        config.rebalance = Some(RebalanceConfig {
            every: EVERY,
            wait: WAIT,
            ..RebalanceConfig::default()
        });
        config
    });
    let began = Instant::ZERO + WAIT;
    let mut driver = Driver::new(Cluster::with_sim(simulation, configs, start));
    driver.register_the_others();
    let struck = (shape != Shape::Calm).then(|| strike(&mut driver, shape));
    if let Some(Struck { node, .. }) = struck {
        let crashes = shape != Shape::Office;
        driver.leaves(node, crashes);
        driver.cluster.sim.run_for(away(seed, shape));
        driver.returns(node, crashes);
    }
    let calm = driver.now().max(began);
    let rest = calm.duration_since(driver.now()) + afterwards;
    driver.cluster.sim.run_for(rest);
    Grown {
        seed,
        shape,
        struck,
        records: driver.cluster.sim.trace(),
        began,
        calm,
    }
}

/// Lets the run go on until a move stands as `shape` strikes it. It looks at the trace every
/// [`LOOK`], which is less than a message takes.
fn strike(driver: &mut Driver, shape: Shape) -> Struck {
    let end = driver.now() + Duration::from_secs(10);
    let mut moves: BTreeMap<u64, u64> = BTreeMap::new();
    // The moves in flight, and whether a leader has taken the change. The office is struck as soon as
    // it has begun so many, by the seed. The first four are begun at once, and the next ones as soon
    // as one is over, so the changes stand at different points.
    let mut in_flight: BTreeMap<u64, bool> = BTreeMap::new();
    let mut begun = 0;
    let least = AT_ONCE as u64 + driver.cluster.sim.seed() % 5;
    loop {
        let read = driver.read;
        driver.look();
        let root = driver.leader(0);
        for record in driver.cluster.sim.trace_from(read) {
            let Some(node) = record.node.map(|node| u64::from(node.get())) else {
                continue;
            };
            let struck = |range: u64, to: u64| Struck {
                node,
                range,
                to,
                at: driver.now(),
            };
            match &record.event {
                TraceEvent::RebalanceMove { range, phase, .. } => {
                    if *phase == RebalancePhase::Began {
                        begun += 1;
                        in_flight.insert(*range, false);
                    } else {
                        in_flight.remove(range);
                    }
                }
                TraceEvent::RaftChangeAccepted { range, .. } => {
                    in_flight.entry(*range).and_modify(|taken| *taken = true);
                }
                TraceEvent::RaftConfig {
                    range, old, joint, ..
                } if !joint && moves.get(range).is_some_and(|to| old.contains(to)) => {
                    in_flight.remove(range);
                }
                _ => {}
            }
            let taken = in_flight.values().filter(|taken| **taken).count();
            let to = |range: &u64| moves.get(range).copied().filter(|_| node != root);
            let found = match (&record.event, shape) {
                (TraceEvent::RaftChangeAccepted { range, .. }, Shape::Leader) => to(range)
                    .filter(|to| *to != node)
                    .map(|to| struck(*range, to)),
                (TraceEvent::RaftChangeAccepted { range, .. }, shape)
                    if shape.strikes_the_office() && taken == AT_ONCE && begun >= least =>
                {
                    moves.get(range).map(|to| Struck {
                        node: root,
                        ..struck(*range, *to)
                    })
                }
                (TraceEvent::RangeReplicaCreated { range, .. }, Shape::Destination) => to(range)
                    .filter(|to| *to == node)
                    .map(|to| struck(*range, to)),
                (
                    TraceEvent::RebalanceMove {
                        range,
                        to,
                        phase: RebalancePhase::Began,
                        ..
                    },
                    _,
                ) => {
                    moves.insert(*range, *to);
                    None
                }
                _ => None,
            };
            if let Some(found) = found {
                return found;
            }
        }
        let seed = driver.cluster.sim.seed();
        assert!(driver.now() < end, "seed {seed}: no move for {shape:?}");
        driver.cluster.sim.run_for(LOOK);
    }
}

impl Grown {
    /// The move that the run's shape struck, with its end.
    #[must_use]
    pub fn struck_move(&self) -> Option<Moved> {
        let struck = self.struck?;
        let mut moves = self.moves().into_iter().rev();
        moves.find(|moved| moved.range == struck.range && moved.began <= struck.at)
    }

    /// The terms in which a leader took the change of the move that was struck, until it ended.
    #[must_use]
    pub fn taken(&self) -> Vec<u64> {
        let Some(moved) = self.struck_move() else {
            return Vec::new();
        };
        let end = moved
            .ended
            .map_or(Instant::from_nanos(u64::MAX), |(at, _)| at);
        let during = self.records.iter();
        let during = during.filter(|record| record.at >= moved.began && record.at <= end);
        during
            .filter_map(|record| match &record.event {
                TraceEvent::RaftChangeAccepted { range, term, .. } if *range == moved.range => {
                    Some(*term)
                }
                _ => None,
            })
            .collect()
    }

    /// The moves that the rebalancers began, in order, each with its end.
    #[must_use]
    pub fn moves(&self) -> Vec<Moved> {
        let mut moves: Vec<Moved> = Vec::new();
        for record in &self.records {
            let (
                Some(node),
                TraceEvent::RebalanceMove {
                    range,
                    from,
                    to,
                    phase,
                },
            ) = (record.node, &record.event)
            else {
                continue;
            };
            let moved = Moved {
                by: u64::from(node.get()),
                range: *range,
                from: *from,
                to: *to,
                began: record.at,
                ended: None,
            };
            if *phase == RebalancePhase::Began {
                moves.push(moved);
                continue;
            }
            let open = moves.iter_mut().rev().find(|open| {
                let same = Moved {
                    began: open.began,
                    ..moved
                };
                **open == same
            });
            if let Some(open) = open {
                open.ended = Some((record.at, *phase));
            }
        }
        moves
    }

    /// The hand-overs that the rebalancers decided.
    #[must_use]
    pub fn decisions(&self) -> Vec<Decision> {
        self.records.iter().filter_map(Decision::of).collect()
    }

    /// How many ranges each node votes on at the run's end, by each range's latest descriptor.
    #[must_use]
    pub fn replicas(&self) -> BTreeMap<u64, usize> {
        let mut latest: BTreeMap<u64, (u64, BTreeSet<u64>)> = BTreeMap::new();
        for record in &self.records {
            if let TraceEvent::RangeCreated {
                range,
                generation,
                voters,
                ..
            }
            | TraceEvent::RangeDescriptor {
                range,
                generation,
                voters,
                ..
            } = &record.event
                && latest.get(range).is_none_or(|(held, _)| held < generation)
            {
                latest.insert(*range, (*generation, voters.iter().copied().collect()));
            }
        }
        counted(latest.into_values().flat_map(|(_, voters)| voters))
    }

    /// How many ranges each node leads at the run's end.
    #[must_use]
    pub fn leads(&self) -> BTreeMap<u64, usize> {
        let mut leaders = BTreeMap::new();
        for record in &self.records {
            lead(&mut leaders, record);
        }
        counted(leaders.into_values().map(|(server, _)| server))
    }

    /// How long after the last act of the driver the last move ended, the last hand-over was
    /// decided, and the last range got a new leader.
    #[must_use]
    pub fn settled_in(&self) -> [Duration; 3] {
        let after =
            |at: Option<Instant>| at.map_or(Duration::ZERO, |at| at.max(self.calm) - self.calm);
        let moved = self
            .moves()
            .iter()
            .filter_map(|moved| moved.ended)
            .map(|(at, _)| at)
            .max();
        let decided = self.decisions().last().map(|decision| decision.at);
        let mut later = self.records.iter().rev();
        let led = later.find(|record| matches!(record.event, TraceEvent::RaftLeader { .. }));
        [
            after(moved),
            after(decided),
            after(led.map(|record| record.at)),
        ]
    }

    /// The moves that a rebalancer gave up, because they were not done within its patience.
    #[must_use]
    pub fn abandoned(&self) -> usize {
        let gave_up = |moved: &Moved| matches!(moved.ended, Some((_, RebalancePhase::Abandoned)));
        self.moves().iter().filter(|moved| gave_up(moved)).count()
    }

    /// What became of the changes of voters.
    #[must_use]
    pub fn changes(&self) -> Changes {
        Changes::of(&self.records)
    }

    /// The offices of the rebalancers, in order.
    #[must_use]
    pub fn offices(&self) -> Vec<Office> {
        Office::of(&self.records)
    }

    /// The replicas that went from one node to another and back.
    #[must_use]
    pub fn to_and_fro(&self) -> Vec<(u64, u64, u64)> {
        let moves = self.moves().into_iter();
        to_and_fro(moves.map(|moved| (moved.range, moved.from, moved.to)))
    }

    /// How many changes of voters went with the leader that had taken them (D-032).
    #[must_use]
    pub fn lost(&self) -> usize {
        self.changes().lost()
    }

    /// The cap on moves, read off the trace (Q31).
    ///
    /// # Errors
    ///
    /// The first time that more were under way.
    pub fn capped(&self) -> Result<(), String> {
        capped(&self.records, AT_ONCE)
    }

    /// Every check of the range layer and of Raft; the cap on moves; rest, `bound` after the last
    /// thing that was done to the cluster, with leaders and replicas spread evenly; and an end for
    /// each move and each change of voters.
    ///
    /// # Errors
    ///
    /// The first that fails, with the seed.
    pub fn check(&self, bound: Duration) -> Result<(), String> {
        checked(self.seed, &self.records)?;
        let said = |what: String| format!("seed {}: {what}", self.seed);
        self.capped().map_err(said)?;
        // Of a move whose rebalancer crashed nobody says the end. Its change has one all the same.
        let silenced = |moved: &Moved| {
            let struck = self.struck.filter(|_| self.shape.crashes_the_office());
            struck.is_some_and(|struck| moved.by == struck.node && moved.began <= struck.at)
        };
        let mut moves = self.moves().into_iter();
        if let Some(open) = moves.find(|moved| moved.ended.is_none() && !silenced(moved)) {
            return Err(said(format!("a move has no end: {open:?}")));
        }
        Changes::of(&self.records).verdict().map_err(said)?;
        rests(&self.records, ALL, [self.began, self.calm], bound).map_err(said)?;
        let held = self.replicas();
        let apart = || {
            said(format!(
                "a node rests with two replicas more than another: {held:?}"
            ))
        };
        even(&held).then_some(()).ok_or_else(apart)
    }
}

/// How often each node of the run is among `nodes`.
fn counted(nodes: impl Iterator<Item = u64>) -> BTreeMap<u64, usize> {
    let mut counted: BTreeMap<u64, usize> = (1..=ALL).map(|node| (node, 0)).collect();
    for node in nodes {
        *counted.entry(node).or_default() += 1;
    }
    counted
}
