//! A cluster that has grown (SHARD.md §7 and §10; Q30, Q31): two empty nodes join the three that hold
//! everything, and the rebalancers move replicas to them and hand leaders over.
//!
//! Nodes 1 to 3 hold 58 user ranges and the two system ranges, as in the runs of [`super`]. The
//! driver registers nodes 4 and 5, which hold nothing. Then the rebalancers begin, with four moves at
//! once. 180 replicas and 60 leaders on five nodes are 36 and 12 for each. So 72 replicas have to
//! move, and 24 leaders. What else happens to the cluster meanwhile is the run's [`Shape`]. In two of
//! them an operator takes node 4 or 5 out again, and the four that stay have 45 and 15 each. In two
//! more, one or two of nodes 1 to 3 lose their stores. No replica there may vote any more, so all of
//! them go, but for those of the two system ranges, which are never moved.
// D-265
// D-277: an operator takes a node out, and nodes lose their stores.

use std::cell::LazyCell;
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use ananke_env::sim::{SimConfig, TraceRecord};
use ananke_env::{Instant, RebalancePhase, RecoveredAs, TraceEvent};
use ananke_raft::apply::{Command, Outcome};
use ananke_raft::client::Reply;
use ananke_raft::core::{RaftConfig, Variants};
use ananke_shard::descriptor::RangeDescriptor;
use ananke_shard::invariants::MOVE_BOUND;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::server::RebalanceConfig;
use ananke_shard::variant::NodeVariants;
use bytes::Bytes;

use super::changes::{Changes, asked_for};
use super::five::ALL;
use super::office::Office;
use super::planned::planned;
use super::rounds::Round;
use super::{
    AWAY, Decision, Driver, EVERY, LOOK, MIDDLE, USER_RANGES, capped, even, lead, rests,
    user_ranges,
};
use crate::r#move::checked;
use crate::raft::{TICK, server_addr};
use crate::ranges::fixture::{Cluster, MoveResult, remove, start, start_move};
use crate::ranges::{
    FIRST_RANGE, META_RANGE, NODES, ROOT_RANGE, SNAPSHOT_THRESHOLD, server_config_of,
};

/// How long after the nodes' start the rebalancers begin. Nodes 4 and 5 are registered by then.
pub const WAIT: Duration = Duration::from_secs(3);

/// How long after the nodes' start they begin in the run of `shape`. In [`Shape::TwoStores`] both
/// stores are lost by then: the third node feeds the first one its replicas again before the second
/// goes, which was back after 22.8 to 23.7 s (199 seeds, 52169460203).
#[must_use]
pub const fn wait(shape: Shape) -> Duration {
    match shape {
        Shape::TwoStores => Duration::from_secs(30),
        Shape::DrainAndOffices => Duration::from_secs(8),
        _ => WAIT,
    }
}

/// How many user ranges there are in the run of `shape`. In [`Shape::TwoStores`] nearly every range
/// has two replicas to replace, 64 in all with 36 ranges. The last move ended 16.3 to 19.8 s after the
/// rebalancers began (199 seeds, 52169460203). With 40 ranges it took up to 26.6 s, and with 58 more
/// than the 30 s that the run had.
#[must_use]
pub const fn ranges(shape: Shape) -> u64 {
    match shape {
        Shape::TwoStores => 36,
        _ => USER_RANGES,
    }
}

/// How many moves may be under way at once: what the rebalancers here are given (Q30).
pub const AT_ONCE: usize = 4;

/// In how many of them a node takes part at most: the default of the policy (Q42).
const PER_NODE: usize = 2;

/// How many moves to it are done before an operator takes a node out: half of its share. So it has
/// replicas and leads ranges, and more are on their way to it.
pub const GIVEN: usize = 18;

/// How long the rebalancers have been at work at the latest when range 0's leader is struck. In this time
/// [`AT_ONCE`] changes were in flight for 215 ms or more in each of 300 runs, all of them of the first
/// four moves. Later on some runs never have so many at once (52118960966).
const SOON: Duration = Duration::from_secs(1);

/// How far apart the moments are of which the seed picks one for that strike.
const MOMENT: Duration = Duration::from_millis(1);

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
    /// The same as [`Shape::Crash`], and from the strike on nodes 4 and 5 stand still for `STILL`. So
    /// the changes that were in flight outlast the takeover, and the next rebalancer finds them all.
    // D-NNN
    CrashAndStill,
    /// An operator takes a node out that has joined ([`leaver`]), once [`GIVEN`] moves to it are done,
    /// it leads a range, and one more move to it is open.
    Drain,
    /// The same, and then the leader of a range crashes that has just taken a move, as in
    /// [`Shape::Leader`].
    DrainAndLeader,
    /// An operator takes a node out that holds nothing yet, while the first moves to it are under way,
    /// and range 0 is handed over at once. The next rebalancer can reach the node, and not the one that
    /// leads the ranges of those moves, which can not reach the node either. So for half a second all
    /// that it hears says that the node is empty. Once it has said so, range 0 is handed back.
    DrainAndOffices,
    /// A bootstrap node loses its store, once [`MIDDLE`] moves are done. It may be the one that leads
    /// range 0, and then nobody says how the moves end that its rebalancer had begun.
    Store,
    /// Two bootstrap nodes lose their stores, one after the other, before the rebalancers begin. The
    /// third leads every range from before that, so each range keeps a leader that it could not elect
    /// any more. An operator had moved the replicas of [`ONE_LEFT`] ranges off the first of the two,
    /// so these have one quarantined replica and the others two.
    TwoStores,
    /// The same as [`Shape::Drain`], and [`MIDDLE`] moves after the command a bootstrap node loses its
    /// store. Some of those moves gave it replicas of ranges that it had been moved off before. Every
    /// user range ends on the three nodes that are left.
    // D-277
    DrainAndStore,
}

/// How long nodes 4 and 5 stand still in [`Shape::CrashAndStill`]. The next rebalancer is at work by then,
/// and it is less than the 2 s after which a leader gives a new server up (D-245).
const STILL: Duration = Duration::from_millis(1_500);

/// How many user ranges, those with the lowest ids, have one quarantined replica and not two in
/// [`Shape::TwoStores`]. By the ids alone they would go first.
pub const ONE_LEFT: u64 = 8;

/// How long the links stay cut in [`Shape::DrainAndOffices`] once the next office has begun. It has some
/// rounds in that time, and it is less than the 2 s after which a leader gives a new server up that
/// it does not hear from (D-245).
const UNHEARD: Duration = Duration::from_millis(500);

/// The node that an operator takes out in the run of `seed`: node 4 or 5.
#[must_use]
pub const fn leaver(seed: u64) -> u64 {
    NODES + 1 + seed % 2
}

impl Shape {
    /// Whether that node crashes.
    const fn crashes_the_office(self) -> bool {
        matches!(self, Self::Crash | Self::Back | Self::CrashAndStill)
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
        Shape::Crash | Shape::CrashAndStill => LONG,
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

/// The node that an operator took out, and how it stood then.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Gone {
    /// The node.
    pub node: u64,
    /// When the first replica of range 0 applied the command.
    pub at: Instant,
    /// How many moves to it were done.
    pub given: usize,
    /// How many ranges it led.
    pub led: usize,
    /// How many moves to it were open.
    pub coming: usize,
}

/// What the office after the first one could not hear of in [`Shape::DrainAndOffices`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Unheard {
    /// The node of that office.
    pub by: u64,
    /// When the links were healed.
    pub until: Instant,
}

/// A node that lost its store.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Lost {
    /// The node.
    pub node: u64,
    /// When it started again.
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
    /// leads range 0, it is the one of those in flight that was begun last.
    pub struck: Option<Struck>,
    /// The node that an operator took out, if the shape has one.
    pub gone: Option<Gone>,
    /// In [`Shape::DrainAndOffices`], what the next rebalancer did not hear of.
    pub unheard: Option<Unheard>,
    /// The nodes that lost their stores, in that order.
    pub lost: Vec<Lost>,
    /// Its trace.
    pub records: Vec<TraceRecord>,
    /// When the rebalancers began.
    pub began: Instant,
    /// From when on nothing is done to the cluster any more.
    pub calm: Instant,
}

/// The cluster of `seed`, as it is until something is done to it: the driver has registered nodes 4 and
/// 5, and the rebalancers begin after [`WAIT`].
fn cluster(seed: u64, shape: Shape, variants: RangeVariants) -> Driver {
    let mut simulation = SimConfig::new(seed);
    simulation.fs.latency_min = Duration::from_micros(100);
    simulation.fs.latency_max = Duration::from_millis(2);
    let configs = (1..=ALL).map(|id| {
        let (raft, node) = (Variants::correct(), NodeVariants::correct());
        let ranges = user_ranges(ranges(shape));
        let mut config = server_config_of(id, raft, node, variants, ranges, SNAPSHOT_THRESHOLD);
        config.rebalance = Some(RebalanceConfig {
            every: EVERY,
            wait: wait(shape),
            ..RebalanceConfig::default()
        });
        config
    });
    let mut driver = Driver::new(Cluster::with_sim(simulation, configs, start));
    driver.register_the_others();
    driver
}

/// The run of `seed`, which goes on for `afterwards` once nothing is done to it any more.
#[must_use]
pub fn run(seed: u64, shape: Shape, variants: RangeVariants, afterwards: Duration) -> Grown {
    let began = Instant::ZERO + wait(shape);
    let mut driver = cluster(seed, shape, variants);
    let (gone, unheard) = match shape {
        Shape::Drain | Shape::DrainAndLeader | Shape::DrainAndStore => {
            (Some(take_out(&mut driver, leaver(seed))), None)
        }
        Shape::DrainAndOffices => {
            let (gone, unheard) = take_out_unheard(&mut driver, leaver(seed), began);
            (Some(gone), Some(unheard))
        }
        _ => (None, None),
    };
    let struck = match shape {
        Shape::Calm
        | Shape::Drain
        | Shape::DrainAndOffices
        | Shape::Store
        | Shape::TwoStores
        | Shape::DrainAndStore => None,
        Shape::DrainAndLeader => Some(strike(&mut driver, Shape::Leader)),
        Shape::Leader | Shape::Destination => Some(strike(&mut driver, shape)),
        Shape::Office | Shape::Crash | Shape::Back | Shape::CrashAndStill => {
            Some(strike_the_office(&mut driver, variants))
        }
    };
    if let Some(Struck { node, .. }) = struck {
        let crashes = shape != Shape::Office;
        driver.leaves(node, crashes);
        let mut gone = away(seed, shape);
        if shape == Shape::CrashAndStill {
            let joined = [NODES + 1, NODES + 2].map(|node| driver.at(node));
            for node in joined {
                driver.cluster.sim.pause(node);
            }
            driver.cluster.sim.run_for(STILL);
            for node in joined {
                driver.cluster.sim.resume(node);
            }
            gone = gone.saturating_sub(STILL);
        }
        driver.cluster.sim.run_for(gone);
        driver.returns(node, crashes);
    }
    // The operator's command counts from its apply. The driver has its answer a little later.
    let lost = match shape {
        Shape::Store | Shape::DrainAndStore => vec![lose_one(&mut driver)],
        Shape::TwoStores => lose_two(&mut driver, began),
        _ => Vec::new(),
    };
    // In the run with three offices it is the heal, and the last hand-over gets no time of its own.
    let last = match (struck, gone, unheard) {
        (_, _, Some(unheard)) => unheard.until,
        (None, Some(gone), None) if lost.is_empty() => gone.at,
        _ => driver.now(),
    };
    let calm = last.max(began);
    let end = calm + afterwards;
    driver.cluster.sim.run_for(end.duration_since(driver.now()));
    Grown {
        seed,
        shape,
        struck,
        gone,
        unheard,
        lost,
        records: driver.cluster.sim.trace(),
        began,
        calm,
    }
}

/// Lets the run go on until `node` has replicas, leads a range and is about to get more, and has the
/// operator take it out then.
fn take_out(driver: &mut Driver, node: u64) -> Gone {
    let seed = driver.cluster.sim.seed();
    let end = driver.now() + Duration::from_secs(30);
    let (mut given, mut coming) = (0, BTreeSet::new());
    let led = loop {
        let read = driver.read;
        driver.look();
        for record in driver.cluster.sim.trace_from(read) {
            let TraceEvent::RebalanceMove {
                range, to, phase, ..
            } = record.event
            else {
                continue;
            };
            if to != node {
                continue;
            }
            if phase == RebalancePhase::Began {
                coming.insert(range);
            } else {
                coming.remove(&range);
                given += usize::from(phase == RebalancePhase::Done);
            }
        }
        let leaders = driver.leaders.values();
        let led = leaders.filter(|(server, _)| *server == node).count();
        if given >= GIVEN && led > 0 && !coming.is_empty() {
            break led;
        }
        assert!(
            driver.now() < end,
            "seed {seed}: node {node} was given {given} replicas and leads {led} ranges"
        );
        driver.cluster.sim.run_for(Duration::from_millis(1));
    };
    command(driver, node, [given, led, coming.len()])
}

/// The operator's command, with `[given, led, coming]` as they are now.
fn command(driver: &mut Driver, node: u64, [given, led, coming]: [usize; 3]) -> Gone {
    let seed = driver.cluster.sim.seed();
    let read = driver.read;
    let address = server_addr(node);
    // The second change of its record: it was added once.
    let is_to_go = Bytes::from(format!("draining {address} 2"));
    assert_eq!(
        driver.cluster.call(ROOT_RANGE, remove(node, address)),
        Reply::Outcome(Outcome::Value(Some(is_to_go))),
        "seed {seed}: node {node} was not taken out"
    );
    let since = driver.cluster.sim.trace_from(read);
    let applied = since
        .iter()
        .find(|record| record.event == TraceEvent::NodeRemoved { node });
    let at = applied.expect("the command was applied").at;
    // What happened meanwhile is no longer there to be struck.
    driver.look();
    Gone {
        node,
        at,
        given,
        led,
        coming,
    }
}

/// [`Shape::DrainAndOffices`]. One node has range 0, and another leads every user range until the
/// rebalancer hands some of them over. The leader of the first range that moves to `node` is cut off,
/// and the third node takes over from the first. A range that the first of them leads by then does not
/// count, since that one has to reach the third: on 48 of 1,000 seeds it leads the first range that
/// moves there, and the next one is taken.
fn take_out_unheard(driver: &mut Driver, node: u64, began: Instant) -> (Gone, Unheard) {
    let seed = driver.cluster.sim.seed();
    let [first, others] = [0, 1].map(|n| 1 + (seed + n) % NODES);
    driver.gather(FIRST_RANGE..FIRST_RANGE + USER_RANGES, others, began);
    driver.gather(ROOT_RANGE..ROOT_RANGE + 1, first, began);
    let (coming, leads) = loop {
        until(driver, 1, |event| {
            let begins = RebalancePhase::Began;
            matches!(event, TraceEvent::RebalanceMove { to, phase, .. } if *to == node && *phase == begins)
        });
        let open = moves_of(&driver.cluster.sim.trace()).into_iter();
        let open = open.filter(|moved| moved.to == node && moved.ended.is_none());
        let led: Vec<_> = open.map(|moved| driver.leader(moved.range)).collect();
        // The old office's node has to reach the next one.
        if let Some(leads) = led.iter().find(|leads| **leads != first) {
            break (led.len(), *leads);
        }
    };
    let next = (1..=NODES).find(|next| ![first, leads].contains(next));
    let next = next.expect("a third node");
    let (from, others) = (driver.at(leads), [driver.at(node), driver.at(next)]);
    driver.cluster.sim.partition(&[from], &others);
    let gone = command(driver, node, [0, 0, coming]);
    hand_root_over(driver, first, next);
    driver.cluster.sim.run_for(UNHEARD);
    driver.cluster.sim.heal();
    let unheard = Unheard {
        by: next,
        until: driver.now(),
    };
    until(driver, 1, |event| {
        matches!(event, TraceEvent::NodeDrained { .. })
    });
    hand_root_over(driver, next, first);
    (gone, unheard)
}

/// Has range 0 handed over from node `from` to node `to`, whose rebalancer begins its office.
fn hand_root_over(driver: &mut Driver, from: u64, to: u64) {
    let command = Command::Transfer { to };
    driver
        .cluster
        .send_at(ROOT_RANGE, command, server_addr(from));
    until(driver, 1, |event| {
        matches!(event, TraceEvent::RebalancerOffice { began: true, .. })
    });
}

/// Lets the run go on until the trace has `count` more records that `what` takes.
fn until(driver: &mut Driver, count: usize, what: impl Fn(&TraceEvent) -> bool) {
    let end = driver.now() + Duration::from_secs(45);
    let mut seen = 0;
    while seen < count {
        let (seed, read) = (driver.cluster.sim.seed(), driver.read);
        assert!(driver.now() < end, "seed {seed}: {seen} records of {count}");
        driver.cluster.sim.run_for(Duration::from_millis(1));
        driver.look();
        let new = driver.cluster.sim.trace_from(read);
        seen += new.iter().filter(|record| what(&record.event)).count();
    }
}

/// `node` loses its store and is back.
fn lose(driver: &mut Driver, node: u64) -> Lost {
    driver.loses_its_store(node);
    let at = driver.now();
    Lost { node, at }
}

/// [`Shape::Store`] and [`Shape::DrainAndStore`]: one of the bootstrap nodes loses its store while
/// replicas move.
fn lose_one(driver: &mut Driver) -> Lost {
    let done = |event: &TraceEvent| {
        let done = RebalancePhase::Done;
        matches!(event, TraceEvent::RebalanceMove { phase, .. } if *phase == done)
    };
    until(driver, MIDDLE, done);
    lose(driver, 1 + driver.cluster.sim.seed() % NODES)
}

/// [`Shape::TwoStores`]: the second node goes once every replica that the first one gets back counts
/// for commits again (D-212). Until then the leader could not do without the second.
fn lose_two(driver: &mut Driver, began: Instant) -> Vec<Lost> {
    let seed = driver.cluster.sim.seed();
    let [stays, first, second] = [0, 1, 2].map(|n| 1 + (seed + n) % NODES);
    let end = FIRST_RANGE + ranges(Shape::TwoStores);
    driver.gather(0..end, stays, began);
    // Two at a time, as a rebalancer would.
    for pair in user_ranges(ONE_LEFT).chunks(2) {
        let asked = pair.iter().map(|range| {
            let key = range.start.clone();
            // Meta takes the descriptor of every range whose leader has just changed, so an answer can
            // take longer than the 300 ms that `call` waits (seed 37 with 36 ranges).
            let at = server_addr(driver.leader(META_RANGE));
            let lookup = Command::Lookup { key };
            let (_, answer) = driver.cluster.send_at(META_RANGE, lookup, at);
            let mut waits = 0..10;
            let known = loop {
                driver.cluster.sim.run_for(Duration::from_millis(300));
                if let Some(known) = answer.lock().unwrap().take() {
                    break known;
                }
                assert!(waits.next().is_some(), "seed {seed}: meta is silent");
            };
            let Reply::Outcome(Outcome::Value(Some(known))) = known else {
                panic!("seed {seed}: meta has no {range:?}");
            };
            let initial = RangeDescriptor::decode(known).expect("a descriptor");
            start_move(&mut driver.cluster, initial, first, NODES + 1)
        });
        let asked: Vec<_> = asked.collect();
        driver.cluster.sim.run_for(Duration::from_millis(800));
        for moved in asked {
            let ended = *moved.lock().unwrap();
            let done = Some(MoveResult::Finished(RebalancePhase::Done));
            assert_eq!(ended, done, "seed {seed}: the operator's moves of {pair:?}");
        }
    }
    let one = lose(driver, first);
    let back = usize::try_from(end - ONE_LEFT).expect("small");
    until(
        driver,
        back,
        |event| matches!(event, TraceEvent::RaftReseedSettled { server, .. } if *server == first),
    );
    let two = lose(driver, second);
    assert!(two.at < began, "seed {seed}: the rebalancers began before");
    vec![one, two]
}

/// Lets the run go on until [`AT_ONCE`] changes are in flight, and gives the node that leads range 0
/// then. Nothing has been done to the cluster before, so another run of the same seed has them at the
/// same moments. That one goes first, and the seed picks one of its moments within [`SOON`]. So every
/// run reaches its point, and the changes stand elsewhere in each: just taken, half fed, about to end,
/// or two of them just taken after two others have ended.
fn strike_the_office(driver: &mut Driver, variants: RangeVariants) -> Struck {
    let seed = driver.cluster.sim.seed();
    let began = Instant::ZERO + WAIT;
    let mut before = cluster(seed, Shape::Calm, variants);
    let soon = (began + SOON).duration_since(before.now());
    before.cluster.sim.run_for(soon);
    let changes = Changes::of(&before.cluster.sim.trace());
    let moments = SOON.as_millis() / MOMENT.as_millis();
    let moments = (0..u32::try_from(moments).expect("small")).map(|n| began + MOMENT * n);
    let four = |at: &Instant| changes.in_flight(*at).len() == AT_ONCE;
    let moments: Vec<Instant> = moments.filter(four).collect();
    assert!(
        !moments.is_empty(),
        "seed {seed}: {} changes in flight at once within {SOON:?}, not {AT_ONCE}",
        changes.most_at_once(began)
    );
    // So that seeds in a row strike far apart.
    let pick = usize::try_from(seed).expect("small") * 37 % moments.len();
    let rest = moments[pick].duration_since(driver.now());
    driver.cluster.sim.run_for(rest);
    driver.look();
    let records = driver.cluster.sim.trace();
    let in_flight = Changes::of(&records).in_flight(driver.now());
    assert_eq!(
        in_flight.len(),
        AT_ONCE,
        "seed {seed}: two runs of it differ"
    );
    let moves = moves_of(&records).into_iter().rev();
    let last = moves
        .filter(|moved| in_flight.contains_key(&moved.range))
        .max_by_key(|moved| moved.began)
        .expect("a rebalancer asked for them");
    Struck {
        node: driver.leader(0),
        range: last.range,
        to: last.to,
        at: driver.now(),
    }
}

/// Lets the run go on until a move stands as `shape` strikes it. It looks at the trace every
/// [`LOOK`], which is less than a message takes.
fn strike(driver: &mut Driver, shape: Shape) -> Struck {
    let end = driver.now() + Duration::from_secs(10);
    let mut moves: BTreeMap<u64, u64> = BTreeMap::new();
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
            let to = |range: &u64| moves.get(range).copied().filter(|_| node != root);
            let found = match (&record.event, shape) {
                (TraceEvent::RaftChangeAccepted { range, .. }, Shape::Leader) => to(range)
                    .filter(|to| *to != node)
                    .map(|to| struck(*range, to)),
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

/// The moves that the rebalancers of `records` began, in order, each with its end.
pub(super) fn moves_of(records: &[TraceRecord]) -> Vec<Moved> {
    let mut moves: Vec<Moved> = Vec::new();
    for record in records {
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

    /// The node that led the range of the struck move as that move ended.
    #[must_use]
    pub fn led_at_its_end(&self) -> Option<u64> {
        let moved = self.struck_move()?;
        let (end, _) = moved.ended?;
        let mut leaders = BTreeMap::new();
        for record in self.records.iter().filter(|record| record.at <= end) {
            lead(&mut leaders, record);
        }
        leaders.get(&moved.range).map(|(server, _)| *server)
    }

    /// Whether the node that went away was being fed then: it had made its replica of the range since
    /// the struck move began, and it had installed no snapshot of the range.
    #[must_use]
    pub fn was_fed(&self) -> bool {
        let (Some(struck), Some(moved)) = (self.struck, self.struck_move()) else {
            return false;
        };
        let (mut made, mut installed) = (false, false);
        let before = self.records.iter();
        for record in before.filter(|record| record.at >= moved.began && record.at <= struck.at) {
            let there = record
                .node
                .is_some_and(|node| u64::from(node.get()) == struck.node);
            match record.event {
                TraceEvent::RangeReplicaCreated { range } if there && range == struck.range => {
                    made = true;
                }
                TraceEvent::RaftSnapshot {
                    server,
                    range,
                    taken: false,
                    ..
                } if (server, range) == (struck.node, struck.range) => installed = true,
                _ => {}
            }
        }
        made && !installed
    }

    /// When the node that was struck said that its office had ended, and when another node said that
    /// its own began, both after the first had gone away.
    #[must_use]
    pub fn office_went(&self) -> Option<(Instant, Instant)> {
        let struck = self.struck?;
        let after = self.records.iter().filter(|record| record.at >= struck.at);
        let said = after.filter_map(|record| match record.event {
            TraceEvent::RebalancerOffice { began, .. } => {
                Some((u64::from(record.node?.get()), began, record.at))
            }
            _ => None,
        });
        let said: Vec<_> = said.collect();
        let (.., ended) = (said.iter()).find(|(node, began, _)| *node == struck.node && !began)?;
        let (.., next) = (said.iter()).find(|(node, began, _)| *node != struck.node && *began)?;
        Some((*ended, *next))
    }

    /// The moves that the rebalancers began, in order, each with its end.
    #[must_use]
    pub fn moves(&self) -> Vec<Moved> {
        moves_of(&self.records)
    }

    /// The hand-overs that the rebalancers decided.
    #[must_use]
    pub fn decisions(&self) -> Vec<Decision> {
        self.records.iter().filter_map(Decision::of).collect()
    }

    /// The voters of each range at the run's end, by its latest descriptor.
    #[must_use]
    pub fn voters(&self) -> BTreeMap<u64, BTreeSet<u64>> {
        self.voters_at(Instant::from_nanos(u64::MAX))
    }

    /// The voters of each range at `at`, by the latest descriptor that some replica had applied.
    #[must_use]
    pub fn voters_at(&self, at: Instant) -> BTreeMap<u64, BTreeSet<u64>> {
        let mut latest: BTreeMap<u64, (u64, BTreeSet<u64>)> = BTreeMap::new();
        for record in self.records.iter().filter(|record| record.at <= at) {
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
        let latest = latest.into_iter();
        latest.map(|(id, (_, voters))| (id, voters)).collect()
    }

    /// How many ranges each node votes on at the run's end.
    #[must_use]
    pub fn replicas(&self) -> BTreeMap<u64, usize> {
        counted(self.voters().into_values().flatten())
    }

    /// How many user ranges each node votes on at the run's end.
    #[must_use]
    pub fn user_replicas(&self) -> BTreeMap<u64, usize> {
        let voters = self.voters().into_iter();
        let user = voters.filter(|(range, _)| *range >= FIRST_RANGE);
        counted(user.flat_map(|(_, voters)| voters))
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

    /// In [`Shape::DrainAndOffices`]: whether the second office asked the nodes while a change was under
    /// way that brings the node which is to go a replica, and could not hear of it. The node gets that
    /// replica once the links are healed, so a word before that would have been wrong.
    ///
    /// # Errors
    ///
    /// What did not come about.
    pub fn unheard_of(&self) -> Result<(), String> {
        let (Some(gone), Some(unheard)) = (self.gone, self.unheard) else {
            return Err("no office took over during a drain".to_owned());
        };
        let rounds = self.rounds().into_iter();
        let asked = rounds.filter(|round| round.by == unheard.by && round.at < unheard.until);
        let asked = asked.count();
        let under_way = self.changes().in_flight(unheard.until);
        let coming = self.moves().into_iter().filter(|moved| {
            moved.to == gone.node && moved.began <= gone.at && under_way.contains_key(&moved.range)
        });
        let coming: BTreeSet<u64> = coming.map(|moved| moved.range).collect();
        let created = self.records.iter().filter_map(|record| match record.event {
            TraceEvent::RangeCreated { range, .. } if coming.contains(&range) => {
                let on = record.node.map(|on| u64::from(on.get()));
                (on == Some(gone.node)).then_some(record.at)
            }
            _ => None,
        });
        let created: Vec<_> = created.collect();
        let after = !created.is_empty() && created.iter().all(|at| *at > unheard.until);
        (asked > 1 && after).then_some(()).ok_or_else(|| {
            format!("{gone:?}, {unheard:?}: {asked} rounds, {coming:?} came at {created:?}")
        })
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

    /// The moves that a rebalancer gave up, because they were not done within its patience, and that
    /// it had begun once nothing was done to the cluster any more.
    pub fn given_up_after(&self) -> impl Iterator<Item = Moved> + use<'_> {
        let gave_up = |moved: &Moved| matches!(moved.ended, Some((_, RebalancePhase::Abandoned)));
        let moves = self.moves().into_iter();
        moves.filter(move |moved| moved.began >= self.calm && gave_up(moved))
    }

    /// The node that led `range` at `at`.
    fn led_by(&self, range: u64, at: Instant) -> Option<u64> {
        let before = self.records.iter().filter(|record| record.at <= at);
        let led = before.filter_map(|record| match record.event {
            TraceEvent::RaftLeader {
                server, range: of, ..
            } if of == range => Some(server),
            _ => None,
        });
        led.last()
    }

    /// Whether every replica that was on a lost store when the rebalancers began was moved once.
    ///
    /// A rebalancer may give such a move up, but only one of a range that is led by a node which
    /// joined, and its change is done all the same: a second move of the range would be one too many.
    /// Such a leader feeds the other node that joined, and both are given replicas without a pause. A
    /// node's one install task takes no chunk and no answer while it installs, which takes about
    /// 0.4 s, so each step of that stream waits for an install and five of them take the 2 s that a
    /// rebalancer waits (seed 2 with 32 ranges, 52170639469).
    ///
    /// # Errors
    ///
    /// What does not hold.
    pub fn replaced_once(&self) -> Result<(), String> {
        let lost = |node: &u64| self.lost.iter().any(|lost| lost.node == *node);
        let held = self.voters_at(self.calm).into_iter();
        let held = held.filter(|(range, _)| *range >= FIRST_RANGE);
        let waited: usize = held
            .map(|(_, voters)| voters.iter().filter(|node| lost(node)).count())
            .sum();
        let moves = self.moves().into_iter();
        let moved = moves.filter(|moved| moved.began >= self.calm).count();
        if moved != waited {
            let seed = self.seed;
            return Err(format!(
                "seed {seed}: {moved} moves for {waited} replicas on lost stores"
            ));
        }
        let mut given_up = self.given_up_after();
        let joined = |node: Option<u64>| node.is_some_and(|node| node > NODES);
        let other = given_up.find(|moved| !joined(self.led_by(moved.range, moved.began)));
        let why = |moved| format!("seed {}: a move was given up: {moved:?}", self.seed);
        other.map_or(Ok(()), |moved| Err(why(moved)))
    }

    /// How long each move of a replica off a node that had lost its store took, from when its
    /// rebalancer began it until it saw it done, the shortest first.
    #[must_use]
    pub fn replacing(&self) -> Vec<Duration> {
        let lost = |node: u64| self.lost.iter().any(|lost| lost.node == node);
        let done = |moved: Moved| match moved.ended {
            Some((at, RebalancePhase::Done)) if lost(moved.from) && moved.began >= self.calm => {
                Some(at.duration_since(moved.began))
            }
            _ => None,
        };
        let mut took: Vec<_> = self.moves().into_iter().filter_map(done).collect();
        took.sort_unstable();
        took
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

    /// Whether no replica went from one node to another and later back.
    ///
    /// The policy moves none to and fro. One goes back where a rebalancer planned with voters that a
    /// change had replaced: it counts a replica where it was, has another one moved between nodes that
    /// are even already, and after that one goes back. A leader that says that no change is under way
    /// says at which generation its descriptor is, so its rebalancer has the voters in force (D-269).
    /// A range that comes back to a node from a third one is not named. Nor is a pair of moves between
    /// which an operator took a node out, a node lost its store or one came back that had been away for
    /// [`LONG`]: the balance goes by other nodes then. Where that last one gave the replica or was given it,
    /// the pair is named all the same. Nothing is taken from a node that is silent, and it comes back as the
    /// fullest.
    ///
    /// # Errors
    ///
    /// The first that went back.
    pub fn went_back(&self) -> Result<(), String> {
        let moves = self.moves();
        let gone = self.gone.iter().map(|gone| gone.at);
        let turned: Vec<Instant> = gone.chain(self.lost.iter().map(|lost| lost.at)).collect();
        let returned = self.back_after_long();
        for (index, back) in moves.iter().enumerate() {
            // What a node was given goes anywhere once an operator takes the node out.
            let leaves = |gone: Gone| gone.node == back.from && back.began >= gone.at;
            if self.gone.is_some_and(leaves) {
                continue;
            }
            let ends = (back.range, back.to, back.from);
            let others = |there: &Moved| {
                let between = |at: Instant| there.began < at && at <= back.began;
                // D-NNN
                let beside = |(node, at)| ![back.from, back.to].contains(&node) && between(at);
                turned.iter().copied().any(between) || returned.is_some_and(beside)
            };
            let mut before = moves[..index].iter();
            if let Some(there) =
                before.find(|there| (there.range, there.from, there.to) == ends && !others(there))
            {
                return Err(format!(
                    "a replica goes back: {there:?}, and later {back:?}"
                ));
            }
        }
        Ok(())
    }

    /// Which node came back that its shape had kept away for [`LONG`], and when. Without a word from it the
    /// rebalancer had left it alone and evened out the others (D-257). It has all that it had, more than
    /// any other by then, and the balance goes by it again. Its replicas leave one by one, since the leaders
    /// that send them are full, and meanwhile the others are evened out among themselves.
    // D-NNN
    fn back_after_long(&self) -> Option<(u64, Instant)> {
        let long = away(self.seed, self.shape) == LONG;
        let struck = self.struck.filter(|_| long)?;
        let is_back = |record: &&TraceRecord| {
            record.at > struck.at
                && matches!(&record.event, TraceEvent::NodeRestarted { node }
                    if u64::from(node.get()) == struck.node)
        };
        let back = self.records.iter().find(is_back)?;
        Some((struck.node, back.at))
    }

    /// Whether each move began with the voters that its range's leader had at that moment.
    ///
    /// # Errors
    ///
    /// The first that did not.
    pub fn planned(&self) -> Result<(), String> {
        planned(&self.records)
    }

    /// The rounds of the rebalancers, in order.
    #[must_use]
    pub fn rounds(&self) -> Vec<Round> {
        Round::of(&self.records)
    }

    /// Whether another rebalancer took over from the one that the shape struck: [`AT_ONCE`] changes
    /// were in flight then, each was over within the bound on a move, and the next office began
    /// something.
    ///
    /// # Errors
    ///
    /// The first of these that is not so.
    pub fn taken_over(&self) -> Result<(), String> {
        let Some(struck) = self.struck else {
            return Err("nobody was struck".into());
        };
        let found = self.changes().in_flight(struck.at);
        if found.len() != AT_ONCE {
            return Err(format!(
                "{} changes were in flight at {struck:?}",
                found.len()
            ));
        }
        let late = |over: &Option<Instant>| over.is_none_or(|over| over > struck.at + MOVE_BOUND);
        if let Some((range, over)) = found.iter().find(|(_, over)| late(over)) {
            return Err(format!(
                "range {range}: the change in flight at {struck:?} was over at {over:?}"
            ));
        }
        let offices = self.offices();
        let mut later = offices.iter().filter(|office| office.began > struck.at);
        let acts = later.any(|office| office.first.is_some());
        let why = || format!("no office after {struck:?} began anything: {offices:?}");
        acts.then_some(()).ok_or_else(why)
    }

    /// How many changes of voters went with the leader that had taken them (D-032).
    #[must_use]
    pub fn lost(&self) -> usize {
        self.changes().lost()
    }

    /// Whether the rebalancer of node `by` has to have read at `at` that the node is to go. Its own
    /// node's replica of range 0 has applied the command by then, and it is one minimum election timeout
    /// later, or a second round has asked since: the first one that asks may have read before. On one of
    /// 1,000 seeds that replica was 147 ms behind the first (seed 881, 52179346992). It leads range 0, so
    /// it is behind by no more than two minimum election timeouts, from the beginning of its office where
    /// that came after the command. A replica that has applied the command later than that, or says
    /// nothing of it, counts as if it had applied it then.
    // D-277
    fn knew(&self, by: u64, at: Instant) -> bool {
        let Some(gone) = self.gone else {
            return false;
        };
        let command = TraceEvent::NodeRemoved { node: gone.node };
        let applied = self.records.iter().find(|record| {
            let on = record.node.map(|node| u64::from(node.get()));
            record.at >= gone.at && on == Some(by) && record.event == command
        });
        let ticks = u32::try_from(RaftConfig::default().election_ticks.0).expect("small");
        let mut offices = self.offices().into_iter().rev();
        let office = offices.find(|office| office.node == by && office.began <= at);
        let bound = gone.at + MOVE_BOUND;
        let latest = office.map(|office| office.began.max(gone.at) + TICK * ticks * 2);
        let latest = latest.map_or(bound, |latest| latest.min(bound));
        let applied = applied.map_or(latest, |record| record.at.min(latest));
        if applied > at {
            return false;
        }
        let asked = |round: &Round| round.by == by && (applied..=at).contains(&round.at);
        at > applied + TICK * ticks || self.rounds().iter().filter(|round| asked(round)).count() > 1
    }

    /// When a rebalancer said that the node which was taken out is empty, after these were found to
    /// hold (SHARD.md §7, Q8):
    ///
    /// - No move to the node begins and no leader is handed to it once a round that had read the
    ///   register before the command can no longer go on. A rebalancer reads its own node's replica,
    ///   which can apply the command later than the first one.
    /// - The word comes once from each office at most, and the last one says it.
    /// - No range names the node at the first word, and it holds no replica at that moment: what was
    ///   removed is deleted too.
    /// - No change of voters that brings the node a replica is in flight at the first word, however it
    ///   ends.
    /// - It is given nothing after that.
    ///
    /// # Errors
    ///
    /// The first that does not hold.
    pub fn emptied(&self) -> Result<Option<Instant>, String> {
        let Some(gone) = self.gone else {
            return Ok(None);
        };
        let node = gone.node;
        let mut late = self.moves().into_iter();
        if let Some(late) = late.find(|moved| moved.to == node && self.knew(moved.by, moved.began))
        {
            return Err(format!(
                "a move to the node that is to go: {gone:?}, {late:?}"
            ));
        }
        let mut late = self.decisions().into_iter();
        if let Some(late) =
            late.find(|decision| decision.to == node && self.knew(decision.by, decision.at))
        {
            return Err(format!(
                "a leader for the node that is to go: {gone:?}, {late:?}"
            ));
        }
        let said = self.records.iter().filter_map(|record| match record.event {
            TraceEvent::NodeDrained { node } => {
                let by = record.node.map(|by| u64::from(by.get()));
                Some((node, record.at, by))
            }
            _ => None,
        });
        let said: Vec<_> = said.collect();
        let offices = self.offices();
        let by = |(_, at, by): &(u64, Instant, Option<u64>)| {
            let mut offices = offices.iter().rev();
            let office = offices.find(|office| Some(office.node) == *by && office.lasts(*at));
            office.map(|office| office.term)
        };
        let terms: BTreeSet<_> = said.iter().map(by).collect();
        let last = offices.last().map(|office| office.term);
        let once = terms.len() == said.len() && !terms.contains(&None);
        let Some(&(who, at, _)) = said.first().filter(|_| once && terms.contains(&last)) else {
            return Err(format!(
                "{gone:?} is called empty at {said:?} in the offices {terms:?}, of which the last is {last:?}"
            ));
        };
        let names = self.voters_at(at).into_iter();
        let mut names = names.filter(|(_, voters)| voters.contains(&node));
        if let Some((range, voters)) = names.next().filter(|_| who == node) {
            return Err(format!(
                "{gone:?} is called empty and votes on {range}: {voters:?}"
            ));
        }
        let mut taken = BTreeMap::new();
        for record in self.records.iter().filter(|record| record.at <= at) {
            if let TraceEvent::RaftChangeAccepted { range, voters, .. } = &record.event {
                taken.insert(*range, voters);
            }
        }
        let in_flight = self.changes().in_flight(at);
        let mut comes = taken.iter().filter(|(_, voters)| voters.contains(&node));
        if let Some((range, voters)) = comes.find(|(range, _)| in_flight.contains_key(*range)) {
            return Err(format!(
                "{gone:?} is called empty at {at:?} and {range} is on its way to {voters:?}"
            ));
        }
        // A placeholder is no replica: a node that was away can still ask here for a vote. What the node
        // holds at the word is what it held before it, whichever record of its own comes next.
        let mut holds = BTreeSet::new();
        let mut called = false;
        for record in &self.records {
            let on = record.node.map(|on| u64::from(on.get()));
            called |= matches!(record.event, TraceEvent::NodeDrained { .. });
            match &record.event {
                _ if on != Some(node) => {}
                TraceEvent::RangeCreated { range, .. } => {
                    holds.insert(*range);
                }
                TraceEvent::RangesRestated { ranges, .. } => {
                    holds = ranges.iter().copied().collect();
                }
                TraceEvent::RangeRemoved { range, .. } => {
                    holds.remove(range);
                }
                _ => {}
            }
            if called && !holds.is_empty() {
                return Err(format!(
                    "{gone:?} is called empty at {at:?} and holds {holds:?}"
                ));
            }
        }
        (who == node)
            .then_some(Some(at))
            .ok_or_else(|| format!("node {who} is called empty"))
    }

    /// The ranges that name `node` in every descriptor up to `at`: configuration placed them there, and
    /// no change has taken them off.
    fn never_left(&self, node: u64, at: Instant) -> BTreeSet<u64> {
        let mut stayed: BTreeMap<u64, bool> = BTreeMap::new();
        for record in self.records.iter().filter(|record| record.at <= at) {
            if let TraceEvent::RangeCreated { range, voters, .. }
            | TraceEvent::RangeDescriptor { range, voters, .. } = &record.event
            {
                *stayed.entry(*range).or_insert(true) &= voters.contains(&node);
            }
        }
        let stayed = stayed.into_iter();
        stayed
            .filter_map(|(range, named)| named.then_some(range))
            .collect()
    }

    /// The nodes that could take a replica of a range on `voters` at `at`: none of its voters, none that
    /// lost its store, and not the one that is to go. A range with a quarantined replica always has one.
    /// Two of the five nodes are none of its voters. Of the two nodes at most that lost their stores or
    /// are to go one is a voter.
    ///
    /// # Panics
    ///
    /// If there is none, since that would excuse any range.
    // D-277
    fn takers(&self, voters: &BTreeSet<u64>, at: Instant) -> Vec<u64> {
        let goes = self.gone.filter(|gone| gone.at <= at);
        let mut out = self.lost.iter().map(|lost| lost.node).collect::<Vec<_>>();
        out.extend(goes.map(|gone| gone.node));
        let takers = (1..=ALL).filter(|node| !voters.contains(node) && !out.contains(node));
        let takers: Vec<u64> = takers.collect();
        assert!(
            !takers.is_empty(),
            "nobody could take a range on {voters:?}"
        );
        takers
    }

    /// How long after the operator's command the last replica was moved off the node.
    #[must_use]
    pub fn left_after(&self) -> Option<Duration> {
        let gone = self.gone?;
        let moves = self.moves().into_iter();
        let ends = moves.filter(|moved| moved.from == gone.node);
        let last = ends.filter_map(|moved| Some(moved.ended?.0)).max()?;
        Some(last.max(gone.at).duration_since(gone.at))
    }

    /// What became of the replicas on the stores that were lost (SHARD.md §7, Q33):
    ///
    /// - Each node was refused with every range that configuration placed there and that never left it,
    ///   and no store of a replica there opened as one that may vote, from then on. A range that came to
    ///   the node by a move, or came back, need not be named: it is fed by a snapshot after the loss, or
    ///   is off the node at the end.
    /// - No move begins while a range that has more quarantined replicas waits: those with two go
    ///   first, then those with one, then the balance. This counts from three rounds after the last
    ///   of the nodes was back, so that a rebalancer has heard of it, and from two rounds after
    ///   something was done to the range that waits.
    /// - A range does not wait while a change of its voters is in flight, also where the rebalancer has
    ///   given its move up by then. It takes no second change before that one is over, so there is
    ///   nothing to do for it first. Two rounds after the change was over, done or not, it waits again
    ///   if it still has such a replica. A change that the leader gave up is over, and one that is
    ///   never over fails [`Changes::verdict`].
    /// - A range does not wait while its leader hangs: the rebalancer has given up two
    ///   moves in which that node takes part, and no leader has told it yet that their changes are over.
    ///   The node has no room for a third move then, and nobody knows for how long. Nor does it wait
    ///   while each node that could take its replica hangs.
    /// - The range that moves is one of them as it was before the move. So a healthy replica of a range
    ///   that has a quarantined one does not go first either, also where no other range has one.
    /// - No user range names such a node at the end.
    ///
    /// It gives how long after the return the last such replica was off.
    ///
    /// # Errors
    ///
    /// The first that does not hold.
    pub fn replaced(&self) -> Result<Option<Duration>, String> {
        let Some(back) = self.lost.last().map(|lost| lost.at) else {
            return Ok(None);
        };
        let is_lost = |node: &u64| self.lost.iter().any(|lost| lost.node == *node);
        let quarantined = |voters: &BTreeSet<u64>| voters.iter().filter(|on| is_lost(on)).count();
        for Lost { node, at } in &self.lost {
            let (mut refused, mut fed) = (BTreeSet::new(), BTreeSet::new());
            for record in self.records.iter().filter(|record| record.at >= *at) {
                match &record.event {
                    TraceEvent::RaftSnapshot {
                        server,
                        range,
                        taken: false,
                        ..
                    } if server == node => {
                        fed.insert(*range);
                    }
                    TraceEvent::RaftReplicaRefused { server, range } if server == node => {
                        refused.insert(*range);
                    }
                    TraceEvent::RaftRecovered {
                        server,
                        range,
                        state: RecoveredAs::Neither,
                        ..
                    } if server == node => {
                        return Err(format!(
                            "node {node} lost its store and may vote on {range}"
                        ));
                    }
                    _ => {}
                }
            }
            let had = self.voters_at(*at).into_iter();
            let had = had.filter(|(_, voters)| voters.contains(node));
            let had: BTreeSet<u64> = had.map(|(range, _)| range).collect();
            let stayed = self.never_left(*node, *at);
            // It also names one that had left the node and was not deleted there yet.
            if !refused.is_superset(&stayed) {
                return Err(format!(
                    "node {node} had {stayed:?} and was refused with {refused:?}"
                ));
            }
            // What came back to the node is not named: the node knows that it had left, and not that it
            // came back. Whatever feeds it there finds a store that may not vote.
            let ends = self.voters();
            let mut given = had.difference(&stayed);
            if let Some(range) = given.find(|range| {
                !refused.contains(*range) && !fed.contains(*range) && ends[*range].contains(node)
            }) {
                return Err(format!(
                    "range {range} had come back to node {node}, which lost its store, and nothing feeds it there"
                ));
            }
        }
        let known = back.max(self.began) + EVERY * 3;
        let changes = self.changes();
        // When a change of the range was last over, as of `by`.
        let ended = |range: u64, by: Instant| {
            let over = changes.over.iter();
            let over = over.filter(|over| over.range == range && over.at <= by);
            over.map(|over| over.at).max()
        };
        // Each user range's latest descriptor, when something was done to it last, and the ranges that
        // have a move open.
        let mut held: BTreeMap<u64, (u64, BTreeSet<u64>)> = BTreeMap::new();
        let mut touched: BTreeMap<u64, Instant> = BTreeMap::new();
        let mut open = BTreeSet::new();
        let mut hanging = Hanging::default();
        let rounds = LazyCell::new(|| self.rounds());
        let mut last = back;
        for record in &self.records {
            hanging.take(record);
            match &record.event {
                TraceEvent::RangeCreated {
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
                } if *range >= FIRST_RANGE => {
                    if held.get(range).is_none_or(|(known, _)| known < generation) {
                        held.insert(*range, (*generation, voters.iter().copied().collect()));
                        touched.insert(*range, record.at);
                    }
                }
                TraceEvent::LeaderTransferDecided { range, .. } => {
                    touched.insert(*range, record.at);
                }
                TraceEvent::RebalanceMove {
                    range, from, phase, ..
                } => {
                    if *phase != RebalancePhase::Began {
                        touched.insert(*range, record.at);
                        open.remove(range);
                        if *phase == RebalancePhase::Done && is_lost(from) {
                            last = last.max(record.at);
                        }
                        continue;
                    }
                    let has = if is_lost(from) {
                        quarantined(&held[range].1)
                    } else {
                        0
                    };
                    let in_flight = changes.in_flight(record.at);
                    let waits = held.iter().find(|(other, (_, voters))| {
                        let since = ended(**other, record.at).max(Some(touched[*other]));
                        quarantined(voters) > has
                            && !open.contains(*other)
                            && !in_flight.contains_key(*other)
                            && since.is_some_and(|since| record.at >= since + EVERY * 2)
                            && record.at >= known
                            && !hanging.leader_hangs(**other, record.at, &rounds)
                            && !self
                                .takers(voters, record.at)
                                .iter()
                                .all(|node| hanging.hangs(*node, record.at, &rounds))
                    });
                    if let Some((other, (_, voters))) = waits {
                        return Err(format!(
                            "range {range} goes from node {from} at {:?} and range {other} waits, on {voters:?}",
                            record.at
                        ));
                    }
                    touched.insert(*range, record.at);
                    open.insert(*range);
                }
                _ => {}
            }
        }
        let mut left = held.iter();
        if let Some((range, (_, voters))) = left.find(|(_, (_, voters))| quarantined(voters) > 0) {
            return Err(format!("range {range} is left on {voters:?}"));
        }
        Ok(Some(last.duration_since(back)))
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
    /// thing that was done to the cluster, with leaders and replicas spread evenly over the nodes that
    /// stay; an end for each move and each change of voters; for each change a move that a rebalancer
    /// had begun, which leaves the leader that took it among the voters ([`asked_for`]); no replica that
    /// goes back; no move that began with voters that its range's leader had replaced; a node that was
    /// taken out is [`emptied`](Self::emptied), and what was on a lost store
    /// [`replaced`](Self::replaced).
    ///
    /// # Errors
    ///
    /// The first that fails, with the seed.
    pub fn check(&self, bound: Duration) -> Result<(), String> {
        checked(self.seed, &self.records)?;
        let said = |what: String| format!("seed {}: {what}", self.seed);
        self.capped().map_err(said)?;
        asked_for(&self.records).map_err(said)?;
        // Of a move whose rebalancer crashed nobody says the end. Its change has one all the same.
        let silenced = |moved: &Moved| {
            let struck = self.struck.filter(|_| self.shape.crashes_the_office());
            let struck = struck.map(|struck| (struck.node, struck.at));
            // A node that lost its store was down until then.
            let lost = self.lost.iter().map(|lost| (lost.node, lost.at));
            let mut crashed = struck.into_iter().chain(lost);
            crashed.any(|(node, at)| moved.by == node && moved.began <= at)
        };
        let mut moves = self.moves().into_iter();
        if let Some(open) = moves.find(|moved| moved.ended.is_none() && !silenced(moved)) {
            return Err(said(format!("a move has no end: {open:?}")));
        }
        Changes::of(&self.records).verdict().map_err(said)?;
        self.went_back().map_err(said)?;
        self.planned().map_err(said)?;
        rests(&self.records, ALL, [self.began, self.calm], bound).map_err(said)?;
        self.emptied().map_err(said)?;
        self.replaced().map_err(said)?;
        let gone = self.gone.iter().map(|gone| gone.node);
        let out: BTreeSet<u64> = gone.chain(self.lost.iter().map(|lost| lost.node)).collect();
        let left = (1..=ALL).filter(|node| !out.contains(node)).count();
        // Where only three nodes are left, each has a replica of every user range, as
        // [`replaced`](Self::replaced) asks. The system ranges are never moved, so nothing could even
        // out what they add there: with 32 user ranges the three rested with 34, 32 and 32 replicas.
        // Only the user ranges count then.
        let mut held = if u64::try_from(left).is_ok_and(|left| left == NODES) {
            self.user_replicas()
        } else {
            self.replicas()
        };
        held.retain(|node, _| !out.contains(node));
        let apart = || {
            said(format!(
                "a node rests with two replicas more than another: {held:?}"
            ))
        };
        even(&held).then_some(()).ok_or_else(apart)
    }
}

/// The moves that the office of now has given up, and whether a node hangs because of them.
///
/// A move that was given up can have a change that goes on. So it keeps its places, at the node that leads
/// its range and at the one that gets the replica, until the range's leader has told the rebalancer that no
/// change is under way. That can take long after the change is over: a leader says so once it has applied it.
// D-277
#[derive(Default)]
struct Hanging {
    /// The node whose rebalancer is in office.
    by: Option<u64>,
    /// Who leads each range.
    leads: BTreeMap<u64, u64>,
    /// By range, the node that the replica was to go to, and when the move was given up.
    given_up: BTreeMap<u64, (u64, Instant)>,
    /// When the office began a move last in which the node takes part.
    room: BTreeMap<u64, Instant>,
}

impl Hanging {
    fn take(&mut self, record: &TraceRecord) {
        match &record.event {
            TraceEvent::RaftLeader { server, range, .. } => {
                self.leads.insert(*range, *server);
            }
            // The next office knows nothing of what this one gave up.
            TraceEvent::RebalancerOffice { began: true, .. } => {
                self.by = record.node.map(|node| u64::from(node.get()));
                self.given_up.clear();
                self.room.clear();
            }
            TraceEvent::RebalanceMove {
                range, to, phase, ..
            } => match phase {
                RebalancePhase::Began => {
                    self.given_up.remove(range);
                    let leader = self.leads.get(range).copied();
                    let both = leader.into_iter().chain([*to]);
                    self.room.extend(both.map(|node| (node, record.at)));
                }
                RebalancePhase::Abandoned => {
                    self.given_up.insert(*range, (*to, record.at));
                }
                _ => {}
            },
            _ => {}
        }
    }

    /// Whether the leader of `range` hangs at `at`.
    fn leader_hangs(&self, range: u64, at: Instant, rounds: &[Round]) -> bool {
        let leader = self.leads.get(&range);
        leader.is_some_and(|leader| self.hangs(*leader, at, rounds))
    }

    /// Whether `node` hangs at `at`: it takes part in [`PER_NODE`] moves that were given up and that the
    /// rebalancer has not heard the end of. Where the office has begun another move with that node since
    /// the last of them was given up, it knew of an end, and the node does not hang.
    fn hangs(&self, node: u64, at: Instant, rounds: &[Round]) -> bool {
        let mine = |round: &&Round| self.by == Some(round.by);
        // The round in which a move is given up says already whether its change is over.
        let heard = |range: u64, since: Instant| {
            let asked = rounds.iter().filter(mine).map(|round| round.at);
            let asked = asked.filter(|asked| *asked <= since).max();
            let mut later = rounds.iter().filter(mine);
            later.any(|round| {
                Some(round.at) >= asked && round.quiet.get(&range).is_some_and(|told| *told <= at)
            })
        };
        let hung = self.given_up.iter().filter(|(range, (to, since))| {
            let takes_part = *to == node || self.leads.get(range) == Some(&node);
            takes_part && !heard(**range, *since)
        });
        let since: Vec<Instant> = hung.map(|(_, (_, since))| *since).collect();
        since.len() >= PER_NODE && since.iter().max() > self.room.get(&node)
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

#[cfg(test)]
mod tests {
    use ananke_env::{MessageId, NodeId, RangeState};
    use ananke_raft::client::{Request, Response};
    use ananke_shard::client::{RangedRequest, RangedResponse};
    use ananke_shard::range::RangeId;
    use ananke_shard::summary::{NodeSummary, ReplicaSummary};

    use super::*;

    /// A move of `range` that node 1's rebalancer begins at `began` and sees done 100 ms later.
    fn moved(range: u64, (from, to): (u64, u64), began: Instant) -> [TraceRecord; 2] {
        let step = Duration::from_millis(100);
        [
            (began, RebalancePhase::Began),
            (began + step, RebalancePhase::Done),
        ]
        .map(|(at, phase)| TraceRecord {
            at,
            decided: at,
            node: Some(NodeId::new(1)),
            event: TraceEvent::RebalanceMove {
                range,
                from,
                to,
                phase,
            },
        })
    }

    /// A run in which an operator took node 4 out at `command`.
    fn drained(command: Instant, records: Vec<TraceRecord>) -> Grown {
        Grown {
            seed: 0,
            shape: Shape::Drain,
            struck: None,
            gone: Some(Gone {
                node: 4,
                at: command,
                given: 1,
                led: 1,
                coming: 1,
            }),
            unheard: None,
            lost: Vec::new(),
            records,
            began: Instant::ZERO,
            calm: command,
        }
    }

    /// Node 1's rebalancer has to know that node 4 is to go from the second round on that asks after
    /// its own replica has applied the command, or 100 ms after that. Until then it goes by what it had
    /// read, however long ago another replica applied it.
    // D-277
    #[test]
    fn a_rebalancer_knows_of_a_drain_from_the_second_round_after_its_own_replica() {
        let command = Instant::ZERO + Duration::from_secs(3);
        let after = |ms: u64| command + Duration::from_millis(ms);
        let on = |node: u8, at: Instant, event: TraceEvent| TraceRecord {
            at,
            decided: at,
            node: Some(NodeId::new(node.into())),
            event,
        };
        let applied = |node: u8, ms: u64| on(node, after(ms), TraceEvent::NodeRemoved { node: 4 });
        let asks = |ms: u64| {
            let request = Request {
                client: 1,
                seq: ms,
                command: Command::NodeSummary,
            };
            let ask = RangedRequest {
                range: ananke_shard::system::ROOT_RANGE,
                generation: 0,
                request,
            };
            let sent = TraceEvent::MessageSent {
                id: MessageId::new(ms),
                from: server_addr(1),
                to: server_addr(4),
                payload: ask.encode().into(),
            };
            on(1, after(ms), sent)
        };
        let run = drained(
            command,
            vec![
                applied(2, 0),
                asks(60),
                applied(1, 150),
                asks(170),
                asks(230),
            ],
        );
        // By when it decides: what another node applied counts for nothing, then the round that may have
        // read before, then the next one.
        for (ms, knew) in [
            (140, false),
            (180, false),
            (229, false),
            (231, true),
            (251, true),
        ] {
            assert_eq!(run.knew(1, after(ms)), knew, "{ms} ms after the command");
        }
        // No round has asked since, and the time alone says it.
        let silent = drained(command, vec![applied(1, 150)]);
        for (ms, knew) in [(250, false), (251, true)] {
            assert_eq!(silent.knew(1, after(ms)), knew, "{ms} ms, no round");
        }
        // Another replica alone has said that it applied the command.
        let unsaid = drained(command, vec![applied(2, 0)]);
        for (ms, knew) in [(4_100, false), (4_101, true)] {
            assert_eq!(unsaid.knew(1, after(ms)), knew, "{ms} ms, not a word");
        }
        // Nobody who has the office is as far behind as that, whether it began before the command or
        // after it, and whether its replica applies the command far too late or never.
        for (began, own, latest) in [
            (2_000, 3_000, 200),
            (4_000, 3_000, 1_200),
            (6_900, 9_000, 4_000),
        ] {
            let began = Instant::ZERO + Duration::from_millis(began);
            let office = on(
                1,
                began,
                TraceEvent::RebalancerOffice {
                    term: 1,
                    began: true,
                },
            );
            let mut records = vec![applied(2, 0), office, applied(1, own)];
            records.sort_by_key(|record| record.at);
            let behind = drained(command, records);
            for (ms, knew) in [(latest + 100, false), (latest + 101, true)] {
                assert_eq!(behind.knew(1, after(ms)), knew, "{ms} ms, too far behind");
            }
        }
    }

    /// Node 4 has a replica of range 3 until `removed`, is to go from 1 s on, and is called empty at 5 s.
    /// The word is false where the replica is still there then, also where its removal is the next that
    /// the node says. It is false as well where a leader has taken a change that brings the node a replica
    /// and that is not over, also where the leader gives it up later.
    // D-277
    #[test]
    fn a_node_is_not_empty_while_it_holds_a_replica_or_a_change_can_bring_one() {
        let after = |ms: u64| Instant::ZERO + Duration::from_millis(ms);
        let says = |removed: u64, over: u64| {
            let on = |ms: u64, node: u8, event: TraceEvent| TraceRecord {
                at: after(ms),
                decided: after(ms),
                node: Some(NodeId::new(node.into())),
                event,
            };
            let holds = |ranges: &[u64]| TraceEvent::RangesRestated {
                ranges: ranges.to_vec(),
                run: 0,
                departed: Vec::new(),
            };
            let comes = TraceEvent::RaftChangeAccepted {
                range: 3,
                voters: vec![1, 2, 4],
                applied: 9,
                term: 1,
            };
            let given_up = TraceEvent::RaftChangeGivenUp {
                range: 3,
                voters: vec![1, 2, 4],
                silent: 4,
                term: 1,
            };
            let office = TraceEvent::RebalancerOffice {
                term: 1,
                began: true,
            };
            let mut records = vec![
                on(100, 1, office),
                on(200, 4, holds(&[3])),
                on(removed, 4, holds(&[])),
                on(4_000, 2, comes),
                on(over, 2, given_up),
                on(5_000, 1, TraceEvent::NodeDrained { node: 4 }),
            ];
            records.sort_by_key(|record| record.at);
            drained(after(1_000), records).emptied()
        };
        assert_eq!(says(3_000, 4_900), Ok(Some(after(5_000))));
        for (removed, over, why) in [
            (5_100, 4_900, "and holds {3}"),
            (3_000, 5_100, "and 3 is on its way to [1, 2, 4]"),
        ] {
            let said = says(removed, over).expect_err(why);
            assert!(said.ends_with(why), "{why}: {said}");
        }
    }

    /// Range 3 is the only one with a quarantined replica, and it is its healthy one that moves.
    // D-277
    #[test]
    fn a_healthy_replica_does_not_go_before_the_quarantined_one_of_its_range() {
        let healthy = TraceEvent::RebalanceMove {
            range: 3,
            from: 1,
            to: 5,
            phase: RebalancePhase::Began,
        };
        let said = with_a_lost_store(&[(3_000, healthy)], 2_700);
        let said = said.expect_err("range 3 waits");
        let named = said.starts_with("range 3 goes from node 1") && said.contains("range 3 waits");
        assert!(named, "{said}");
    }

    /// What the check of the lost stores says of a run in which node 2 lost its store. Range 3 has a
    /// replica there and one on nodes 1 and 3. The rebalancer moves it to node 4 and gives that up after
    /// two seconds, at 2.6 s. `then` is what else is traced, by its millisecond. At `begins` range 4 goes
    /// from node 1 to node 5, for the balance alone. After 9 s range 3 has left node 2.
    fn with_a_lost_store(then: &[(u64, TraceEvent)], begins: u64) -> Result<(), String> {
        let after = |ms: u64| Instant::ZERO + Duration::from_millis(ms);
        let names = |range: u64, generation: u64, voters: [u64; 3]| TraceEvent::RangeDescriptor {
            range,
            index: generation,
            applied: generation,
            start: Bytes::new(),
            end: Bytes::new(),
            generation,
            voters: voters.to_vec(),
            state: RangeState::Live,
        };
        let moves = |range: u64, (from, to): (u64, u64), phase| TraceEvent::RebalanceMove {
            range,
            from,
            to,
            phase,
        };
        let refused = TraceEvent::RaftReplicaRefused {
            server: 2,
            range: 3,
        };
        let mut events = vec![
            (0, names(3, 1, [1, 2, 3])),
            (0, names(4, 1, [1, 3, 4])),
            (100, refused),
            (600, moves(3, (2, 4), RebalancePhase::Began)),
            (2_600, moves(3, (2, 4), RebalancePhase::Abandoned)),
            (begins, moves(4, (1, 5), RebalancePhase::Began)),
            (9_000, names(3, 9, [1, 3, 4])),
        ];
        events.extend_from_slice(then);
        events.sort_by_key(|(ms, _)| *ms);
        let records = events.into_iter().map(|(ms, event)| TraceRecord {
            at: after(ms),
            decided: after(ms),
            node: Some(NodeId::new(1)),
            event,
        });
        let run = Grown {
            shape: Shape::Store,
            gone: None,
            lost: vec![Lost {
                node: 2,
                at: after(100),
            }],
            ..drained(after(100), records.collect())
        };
        run.replaced().map(|_| ())
    }

    /// Node 1, which leads range 3 in term 1, takes the change of it to nodes 1, 3 and 4.
    fn takes() -> TraceEvent {
        TraceEvent::RaftChangeAccepted {
            range: 3,
            voters: vec![1, 3, 4],
            applied: 9,
            term: 1,
        }
    }

    /// Its last configuration, which that change comes to.
    fn done() -> TraceEvent {
        TraceEvent::RaftConfig {
            server: 1,
            range: 3,
            index: 11,
            old: vec![1, 3, 4],
            new: Vec::new(),
            joint: false,
            learners: Vec::new(),
        }
    }

    /// That the balance began although range 3 waits, in the words of the check.
    fn waits(said: Result<(), String>, what: &str) {
        let said = said.expect_err(what);
        let named = said.starts_with("range 4 goes from node") && said.contains("range 3 waits");
        assert!(named, "{what}: {said}");
    }

    /// The rebalancer gave the move of a quarantined replica up and its change goes on. Then the range
    /// has what it needs, and the balance may go on beside it, however long that takes.
    // D-277
    #[test]
    fn a_range_does_not_wait_while_a_change_of_it_is_in_flight() {
        let goes_on = [(700, takes()), (9_000, done())];
        for begins in [2_800, 4_000, 8_999] {
            let said = with_a_lost_store(&goes_on, begins);
            assert_eq!(said, Ok(()), "the balance begins at {begins} ms");
        }
    }

    /// That change is over at 4 s and every descriptor still has the quarantined replica: its leader gave
    /// the change up, or it went with its leader, or it was done and nobody has applied that. The range
    /// waits again two rounds later.
    // D-277
    #[test]
    fn a_range_waits_again_two_rounds_after_a_change_of_it_was_over() {
        let given_up = TraceEvent::RaftChangeGivenUp {
            range: 3,
            voters: vec![1, 3, 4],
            silent: 4,
            term: 1,
        };
        let another_leads = TraceEvent::RaftLeader {
            server: 3,
            range: 3,
            term: 2,
            last_index: 9,
        };
        for (what, end) in [
            ("its leader gave it up", given_up),
            ("it went with its leader", another_leads),
            ("it was done", done()),
        ] {
            let over = [(700, takes()), (4_000, end)];
            assert_eq!(with_a_lost_store(&over, 4_199), Ok(()), "{what}");
            for begins in [4_200, 8_999] {
                waits(with_a_lost_store(&over, begins), what);
            }
        }
    }

    /// No leader ever took a change for the move that was given up. What the rebalancer had begun
    /// excuses nothing: the range waits from two rounds after that.
    // D-277
    #[test]
    fn a_range_waits_whose_move_was_given_up_and_never_became_a_change() {
        assert_eq!(with_a_lost_store(&[], 2_799), Ok(()));
        for begins in [2_800, 8_999] {
            waits(with_a_lost_store(&[], begins), "no change was ever taken");
        }
    }

    /// The descriptor of `range` at `generation`.
    fn names(range: u64, generation: u64, voters: [u64; 3]) -> TraceEvent {
        TraceEvent::RangeDescriptor {
            range,
            index: generation,
            applied: generation,
            start: Bytes::new(),
            end: Bytes::new(),
            generation,
            voters: voters.to_vec(),
            state: RangeState::Live,
        }
    }

    /// What a rebalancer says of its move of `range`.
    fn says(range: u64, (from, to): (u64, u64), phase: RebalancePhase) -> TraceEvent {
        TraceEvent::RebalanceMove {
            range,
            from,
            to,
            phase,
        }
    }

    /// A range that had a replica on node 2 as that one lost its store, and who leads it.
    fn had(range: u64, voters: [u64; 3], server: u64) -> [(u64, u64, TraceEvent); 3] {
        let leads = TraceEvent::RaftLeader {
            server,
            range,
            term: 1,
            last_index: 1,
        };
        let refused = TraceEvent::RaftReplicaRefused { server: 2, range };
        [
            (0, 1, names(range, 1, voters)),
            (0, server, leads),
            (100, 2, refused),
        ]
    }

    /// At `ms` node 1's rebalancer asks node 4, which leads the ranges 5 and 6, and has the answer 2 ms later.
    /// There is still a change of the ranges `changing` under way by it.
    fn told(ms: u64, changing: &[u64]) -> Vec<(u64, u64, TraceEvent)> {
        let (client, seq) = (1, ms);
        let request = Request {
            client,
            seq,
            command: Command::NodeSummary,
        };
        let asked = RangedRequest {
            range: ananke_shard::system::ROOT_RANGE,
            generation: 0,
            request,
        };
        let replicas = [5, 6].map(|range| ReplicaSummary {
            range: RangeId(range),
            term: 1,
            generation: 1,
            leads: true,
            quarantined: false,
            changing: changing.contains(&range),
            swaps: None,
            handing_over: false,
            live: true,
        });
        let summary = NodeSummary {
            reseeded: false,
            replicas: replicas.to_vec(),
        };
        let reply = Reply::Outcome(Outcome::Value(summary.encode()));
        let answer = RangedResponse {
            range: ananke_shard::system::ROOT_RANGE,
            response: Response { client, seq, reply },
        };
        let (one, four) = (server_addr(1), server_addr(4));
        let id = MessageId::new(ms * 2 + 1);
        let asks = TraceEvent::MessageSent {
            id: MessageId::new(ms * 2),
            from: one,
            to: four,
            payload: asked.encode().into(),
        };
        let answers = TraceEvent::MessageSent {
            id,
            from: four,
            to: one,
            payload: answer.encode().into(),
        };
        let has = TraceEvent::MessageDelivered {
            id,
            from: four,
            to: one,
            len: answer.encode().len(),
            dup: false,
        };
        vec![(ms, 1, asks), (ms + 1, 4, answers), (ms + 2, 1, has)]
    }

    /// That node 1's rebalancer takes office.
    fn office(term: u64) -> TraceEvent {
        TraceEvent::RebalancerOffice { term, began: true }
    }

    /// What the check of the lost stores says of a run in which the ranges 3, 5 and 6 had a replica on the
    /// store that node 2 lost. `leads` leads range 3 and node 4 the other two. The changes of 5 and 6,
    /// which bring a replica to node 1, are done at 2 s, and node 4 says until 2.8 s that they go on. So
    /// node 1's rebalancer gives the move of 5 up at 2.6 s, and says at 2.7 s that the one of 6 `ends`.
    /// `then` is what else is traced, by its millisecond and its node.
    ///
    /// At `begins` range 4 goes from node 1 to node 5, for the balance. Where an operator takes node 5
    /// `out`, as node 2 loses its store, range 4 goes from there to node 4.
    fn with_two_given_up(
        (leads, out): (u64, bool),
        then: &[(u64, u64, TraceEvent)],
        ends: RebalancePhase,
        begins: u64,
    ) -> Result<(), String> {
        let (on, less_urgent) = if out {
            ([1, 3, 5], (5, 4))
        } else {
            ([1, 3, 4], (1, 5))
        };
        let mut events = vec![
            (0, 1, office(1)),
            (0, 1, names(4, 1, on)),
            (600, 1, says(5, (2, 1), RebalancePhase::Began)),
            (700, 1, says(6, (2, 1), RebalancePhase::Began)),
            (2_000, 4, names(5, 2, [1, 3, 4])),
            (2_000, 4, names(6, 2, [1, 3, 4])),
            (2_600, 1, says(5, (2, 1), RebalancePhase::Abandoned)),
            (2_700, 1, says(6, (2, 1), ends)),
            (begins, 1, says(4, less_urgent, RebalancePhase::Began)),
            (9_000, 4, names(3, 9, [1, 3, 4])),
        ];
        events.extend(had(3, [2, 3, 4], leads));
        events.extend([5, 6].iter().flat_map(|range| had(*range, [2, 3, 4], 4)));
        events.extend(
            [2_590, 2_690, 2_790]
                .iter()
                .flat_map(|ms| told(*ms, &[5, 6])),
        );
        events.extend_from_slice(then);
        events.sort_by_key(|(ms, _, _)| *ms);
        let records = events.into_iter().map(|(ms, node, event)| TraceRecord {
            at: Instant::ZERO + Duration::from_millis(ms),
            decided: Instant::ZERO + Duration::from_millis(ms),
            node: Some(NodeId::new(node.try_into().expect("small"))),
            event,
        });
        with_two_out(&[2], out.then_some(5), records.collect())
            .replaced()
            .map(|_| ())
    }

    /// A run in which these nodes `lost` their stores at 100 ms and `goes` was taken out then.
    fn with_two_out(lost: &[u64], goes: Option<u64>, records: Vec<TraceRecord>) -> Grown {
        let at = Instant::ZERO + Duration::from_millis(100);
        let lost = lost.iter().map(|node| Lost { node: *node, at });
        Grown {
            shape: Shape::Store,
            gone: goes.map(|node| Gone {
                node,
                at,
                given: 0,
                led: 0,
                coming: 0,
            }),
            lost: lost.collect(),
            ..drained(at, records)
        }
    }

    /// Node 4 leads the ranges 3, 5 and 6. The rebalancer has no room there for range 3, since it gave the
    /// moves of the other two up. So range 3 does not wait, and range 4 may go for the balance. It waits
    /// once the rebalancer knows of the end of one of the two.
    // D-277
    #[test]
    fn a_range_does_not_wait_while_its_leader_hangs() {
        let run = |then: &[_], ends, begins| with_two_given_up((4, false), then, ends, begins);
        let given_up = RebalancePhase::Abandoned;
        for begins in [2_701, 3_000, 8_999] {
            assert_eq!(run(&[], given_up, begins), Ok(()), "at {begins} ms");
        }
        waits(run(&[], given_up, 2_699), "one was given up so far");
        waits(run(&[], RebalancePhase::Done, 3_000), "the other was done");
        let next = [(2_800, 3, office(2))];
        waits(run(&next, given_up, 3_000), "another office gave them up");
        let heard = told(2_890, &[5]);
        assert_eq!(run(&heard, given_up, 2_891), Ok(()), "on its way");
        waits(run(&heard, given_up, 2_893), "node 4 said that 6 is done");
        let mut with_node_4 = had(7, [1, 2, 3], 1).to_vec();
        with_node_4.push((2_900, 1, says(7, (2, 4), RebalancePhase::Began)));
        with_node_4.push((9_000, 1, names(7, 2, [1, 3, 4])));
        waits(run(&with_node_4, given_up, 3_000), "node 4 had room for 7");
    }

    /// Node 3 leads range 3 here and has room. Node 5 is to go, so node 1 alone could take what the range
    /// has on the lost store, and both moves that were given up go there. Range 3 does not wait for that
    /// node, and range 4 may go off node 5. It waits where node 1 has room for one more, and where node 5
    /// stays and could take the replica.
    // D-277
    #[test]
    fn a_range_does_not_wait_while_each_node_that_could_take_it_hangs() {
        let given_up = RebalancePhase::Abandoned;
        let run = |then: &[_], ends, begins| with_two_given_up((3, true), then, ends, begins);
        for begins in [2_701, 3_000, 8_999] {
            assert_eq!(run(&[], given_up, begins), Ok(()), "at {begins} ms");
        }
        waits(run(&[], given_up, 2_699), "one was given up so far");
        waits(run(&[], RebalancePhase::Done, 3_000), "the other was done");
        let heard = told(2_890, &[5]);
        waits(run(&heard, given_up, 2_893), "node 4 said that 6 is done");
        let stays = with_two_given_up((3, false), &[], given_up, 3_000);
        waits(stays, "node 5 could take it");
    }

    /// Two stores are lost and a third node is to go, which no shape does. Nobody could take a range that
    /// is on the other nodes and one of these. The check stops there: it does not excuse the range.
    // D-277
    #[test]
    #[should_panic(expected = "nobody could take a range on {2, 3, 4}")]
    fn a_range_that_nobody_could_take_is_not_excused() {
        let run = with_two_out(&[1, 2], Some(5), Vec::new());
        run.takers(&BTreeSet::from([2, 3, 4]), run.calm);
    }

    /// An operator takes node 4 out. What the node was given goes anywhere from then on, also to where
    /// it came from, whenever it came. Of two moves on the same side of the command no other replica may
    /// go back: not one that left node 4 before the command, and not one that leaves node 5, which stays.
    // D-277
    #[test]
    fn only_what_leaves_a_node_that_is_to_go_may_go_back() {
        let second = |n: u64| Instant::ZERO + Duration::from_secs(n);
        let command = second(3);
        let verdict = |moves: &[[TraceRecord; 2]]| drained(command, moves.concat()).went_back();
        let off_the_drained = [moved(2, (1, 4), second(1)), moved(2, (4, 1), command)];
        assert_eq!(verdict(&off_the_drained), Ok(()));
        let came_late = [moved(2, (1, 4), second(4)), moved(2, (4, 1), second(5))];
        assert_eq!(verdict(&came_late), Ok(()));
        let before_the_command = [moved(2, (1, 4), second(1)), moved(2, (4, 1), second(2))];
        let off_another = [moved(3, (2, 5), second(4)), moved(3, (5, 2), second(5))];
        let both = [off_the_drained.clone(), off_another.clone()].concat();
        for (what, moves) in [
            ("before the command", &before_the_command[..]),
            ("off a node that stays", &off_another[..]),
            ("side by side", &both[..]),
        ] {
            let said = verdict(moves).expect_err(what);
            assert!(said.starts_with("a replica goes back"), "{what}: {said}");
            let range = if what == "before the command" { 2 } else { 3 };
            assert!(said.contains(&format!("range: {range}")), "{what}: {said}");
        }
    }

    /// At 3 s an operator takes node 4 out, or node 1 loses its store. The balance goes by other nodes
    /// from then on, so a replica that went from node 2 to node 5 before that may go back after it. One
    /// that goes there and back on one side of that moment is named, and so is one that went there a
    /// second time after it.
    // D-277
    #[test]
    fn a_replica_may_go_back_once_the_balance_goes_by_other_nodes() {
        let ms = |n: u64| Instant::ZERO + Duration::from_millis(n);
        let taken_out = |records: Vec<TraceRecord>| drained(ms(3_000), records);
        let lost = |records: Vec<TraceRecord>| Grown {
            shape: Shape::Store,
            gone: None,
            lost: vec![Lost {
                node: 1,
                at: ms(3_000),
            }],
            ..drained(ms(3_000), records)
        };
        let there = |at: u64| moved(3, (2, 5), ms(at));
        let back = |at: u64| moved(3, (5, 2), ms(at));
        for (what, loses) in [("a node is taken out", false), ("a store is lost", true)] {
            let run = |records| {
                if loses {
                    lost(records)
                } else {
                    taken_out(records)
                }
            };
            for back_at in [3_000, 5_000] {
                let across = run([there(2_999), back(back_at)].concat());
                assert_eq!(across.went_back(), Ok(()), "{what}, back at {back_at} ms");
            }
            for (side, moves) in [
                ("before", [there(1_000), back(2_999)].concat()),
                ("after", [there(3_000), back(5_000)].concat()),
                (
                    "again",
                    [there(1_000), back(4_000), there(5_000), back(6_000)].concat(),
                ),
            ] {
                let said = run(moves).went_back().expect_err(what);
                let named = said.starts_with("a replica goes back") && said.contains("range: 3");
                assert!(named, "{what}, {side}: {said}");
            }
        }
    }

    /// Node 3 crashes at 1 s, and with [`LONG`] it is back when the others have been evened out without it. So a
    /// replica that went from node 2 to node 5 before that may go back after it. One that goes there and
    /// back on one side of that moment is named, also across the crash. So is one that node 3 itself gave and
    /// is given back, or was given and gives back. And a node that was away for a short time changes nothing.
    // D-NNN
    #[test]
    fn a_replica_may_go_back_once_a_node_is_back_that_was_long_away() {
        let ms = |n: u64| Instant::ZERO + Duration::from_millis(n);
        let run = |shape: Shape, (one, other): (u64, u64), went: u64, came: u64| {
            let node = NodeId::new(3);
            let at = ms(1_000) + away(0, shape);
            let returns = TraceRecord {
                at,
                decided: at,
                node: Some(node),
                event: TraceEvent::NodeRestarted { node },
            };
            let moves = [
                moved(3, (one, other), ms(went)),
                moved(3, (other, one), ms(came)),
            ];
            let mut records = moves.concat();
            records.push(returns);
            records.sort_by_key(|record| record.at);
            let struck = Struck {
                node: 3,
                range: 3,
                to: 5,
                at: ms(1_000),
            };
            Grown {
                shape,
                struck: Some(struck),
                gone: None,
                ..drained(ms(1_000), records)
            }
            .went_back()
        };
        for shape in [Shape::Crash, Shape::CrashAndStill] {
            for (went, came) in [(900, 11_000), (900, 14_000), (5_000, 14_000)] {
                let said = run(shape, (2, 5), went, came);
                assert_eq!(said, Ok(()), "{shape:?}, {went}, {came}");
            }
            for (went, came) in [(900, 10_999), (5_000, 9_000), (11_000, 12_000)] {
                let said = run(shape, (2, 5), went, came).expect_err("on one side of the return");
                assert!(said.starts_with("a replica goes back"), "{said}");
            }
            for ends in [(3, 4), (4, 3)] {
                let said = run(shape, ends, 900, 14_000).expect_err("a move of the node itself");
                assert!(said.starts_with("a replica goes back"), "{said}");
            }
        }
        let said = run(Shape::Back, (2, 5), 900, 14_000).expect_err("away for half a second");
        assert!(said.starts_with("a replica goes back"), "{said}");
    }

    /// Node 2 loses its store after 100 ms and has two ranges then. Range 3 never left it, so the node
    /// is refused with it. Range 5 did not leave it either, or had left it and came back. In the second
    /// case nothing has to name it, and something has to feed it there, or it is off the node at the end.
    // D-277
    #[test]
    fn a_lost_store_is_refused_with_what_never_left_it_and_fed_with_what_came_back() {
        let names = |generation: u64, voters: [u64; 3]| TraceEvent::RangeDescriptor {
            range: 5,
            index: generation,
            applied: generation,
            start: Bytes::new(),
            end: Bytes::new(),
            generation,
            voters: voters.to_vec(),
            state: RangeState::Live,
        };
        let refused = TraceEvent::RaftReplicaRefused {
            server: 2,
            range: 5,
        };
        let snapshot = |server: u64, taken: bool| TraceEvent::RaftSnapshot {
            server,
            range: 5,
            last_index: 9,
            last_term: 1,
            taken,
        };
        let first = (0, names(1, [1, 2, 3]));
        let off = (9_000, names(4, [1, 3, 4]));
        let came_back = [
            first.clone(),
            (10, names(2, [1, 3, 4])),
            (20, names(3, [1, 2, 3])),
        ];
        // The balance begins before the check of the order looks.
        let run = |of_5: &[&[(u64, TraceEvent)]]| with_a_lost_store(&of_5.concat(), 300);
        let stayed = [first, off.clone()];
        assert_eq!(run(&[&stayed, &[(100, refused)]]), Ok(()));
        let said = run(&[&stayed]).expect_err("it never left the node and nothing refuses it");
        let had = "node 2 had {3, 5} and was refused with {3}";
        assert_eq!(said, had);
        assert_eq!(run(&[&came_back, &[off]]), Ok(()), "it is off at the end");
        let not_fed = "range 5 had come back to node 2";
        for (what, then, says) in [
            ("nothing feeds it", vec![], not_fed),
            ("another is fed", vec![(200, snapshot(3, false))], not_fed),
            (
                "it takes one itself",
                vec![(200, snapshot(2, true))],
                not_fed,
            ),
            ("before the loss", vec![(99, snapshot(2, false))], not_fed),
            ("fed", vec![(200, snapshot(2, false))], "range 5 is left on"),
        ] {
            let said = run(&[&came_back, &then]).expect_err(what);
            assert!(said.starts_with(says), "{what}: {said}");
        }
    }
}
