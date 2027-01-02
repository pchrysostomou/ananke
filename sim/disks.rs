//! A node that comes back on another disk than its own (RAFT.md §3; ananke#43, D-305).
//!
//! What a server has voted and what it has said that it holds is on its disk. Whoever counts on that
//! word is wrong once the disk is another one, and nothing on an empty disk can tell the node so.
//!
//! **The shape** ([`run`]). Three nodes hold the four user ranges and the two system ranges, and
//! clients read and write in the user ranges throughout, under the network of [`mod@crate::ranges`],
//! which drops and doubles.
//!
//! 1. The leader of one user range is cut off, alone. The two others elect a leader and go on: what
//!    they commit now, the one that is cut off does not hold.
//! 2. One of the two loses its power, and its machine comes back with the disk that the run says
//!    ([`Finds`]).
//! 3. The other one goes away, cut off or without power, and the one that was cut off is back. So the
//!    node that lost its power and the one that holds nothing of the last writes are two of three.
//! 4. Everybody is there again.
//!
//! On its own disk the node knows its vote and its log. It votes for nobody who has less, and leads
//! itself. On an empty one it votes as one that has never voted. Then the one that was cut off can lead
//! without entries whose writes were acknowledged, and in the term in which the other one led.
//!
//! **Two places** ([`Stands`]). One of the three founding nodes finds no store and writes the first
//! state of a new cluster: it *founds again*, in every range. A node beyond them founds nothing. It
//! hears of the range by the first message that the range sends it, keeps a placeholder of it, and that
//! one votes with an empty log, since nothing on the empty disk says that the node ever held the range
//! (D-251). For this place an operator first moves the range from node 3 to node 4.
//!
//! The node that runs is chosen in one place, `Stage::start`, by what each node [`Knows`]: today's knows
//! nothing of itself. The other one has a `NODE` on its disk, and on an empty one it waits for an order,
//! silent in every range ([`Report::silent`]).
// D-305: a node on another disk. D-309: one that knows who it is.

use std::collections::BTreeSet;
use std::io;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::sim::{Disk, Sim, TraceRecord};
use ananke_env::{Clock, Environment, Instant, Network, NodeId, RebalancePhase, TraceEvent};
use ananke_raft::ServerId;
use ananke_raft::core::Variants;
use ananke_raft::invariants::election_safety;
use ananke_shard::identity::named::name;
use ananke_shard::identity::{Named, Variant};
use ananke_shard::movement::{self, MoveDriver, MoveStart};
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::server::ServerConfig;
use ananke_shard::variant::NodeVariants;
use moirae_sched::Pcg32;

use crate::lin::{self, History};
use crate::raft::{self, Cluster, Run, SharedStats, node_of_server};
use crate::ranges::{self, FIRST_RANGE, HOSTED, NODES, RANGES, Schedule};

/// The node beyond the three.
const BEYOND: u64 = NODES + 1;
/// How many clients read and write.
const CLIENTS: u64 = 3;
/// The operator who moves a range, as a client of the nodes.
const OPERATOR: u64 = 800;
/// How long the operator waits for an answer before it asks again.
const ANSWER: Duration = Duration::from_millis(100);
/// The longest that the move takes, with what the network swallows and is asked for again.
const MOVES: Duration = Duration::from_secs(30);
/// How long the cluster runs before anything happens.
const WARMUP: Duration = Duration::from_millis(1500);
/// The longest that the two others take to elect a leader.
const PATIENCE: Duration = Duration::from_secs(4);
/// The slice in which the run waits for that.
const SLICE: Duration = Duration::from_millis(5);
/// How long the two others go on with their leader, at least, and as much again at most.
const WRITES: Duration = Duration::from_millis(300);
/// How long the node is down, at least and at most.
const DOWN: (u64, u64) = (20, 300);
/// How long the node that came back and the one that was cut off are alone.
const ALONE: Duration = Duration::from_millis(1500);
/// How long everybody is there at the end.
const SETTLE: Duration = Duration::from_secs(2);

/// Which disk the node finds when it starts again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Finds {
    /// Its own, as the loss of power left it. The control: every check holds.
    ItsOwn,
    /// An empty one: the disk was replaced, or is not mounted.
    Nothing,
    /// A copy of its own, taken at a loss of power before the shape began, as a restored backup is.
    AnOlderCopy,
}

/// What each node of the cluster knows of itself.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Knows {
    /// Nothing: the node of today, which goes by its configuration (`identity: None`).
    Nothing,
    /// Who it is, by the `NODE` that an `init` has left on its disk, under these rules.
    Itself(Variant),
}

/// Where the node stands that loses its power.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stands {
    /// Among the three founding nodes, which hold every range from the start. It is the follower of
    /// the two that go on.
    AmongTheThree,
    /// Beyond them: node 4, which founds nothing and holds one user range, that an operator moved to it
    /// from node 3. It may lead that range when it loses its power.
    Beyond,
}

/// One run.
#[derive(Debug)]
pub struct Report {
    /// Where the node stands that lost its power.
    pub stands: Stands,
    /// Which disk the node found.
    pub finds: Finds,
    /// The user range that the shape is about: one of its nodes was cut off.
    pub range: u64,
    /// The node that was cut off, and holds nothing of the last writes.
    pub behind: u64,
    /// The node that lost its power.
    pub lost: u64,
    /// The node that went away when that one came back.
    pub away: u64,
    /// The records between the start of the node that lost its power and the return of the one that
    /// went away: from the first to the one behind the last.
    alone: (usize, usize),
    /// The run as the raft sweep reads one, with its checks ([`raft::Report::check`]).
    pub checked: raft::Report,
}

impl Report {
    /// Every check of the raft sweep, those of the range layer and of the clients' history among
    /// them. Where a range has moved, also those for a range whose nodes change: checks 13 and 15.
    ///
    /// # Errors
    ///
    /// The first violation, with the seed.
    pub fn check(&self) -> Result<(), String> {
        if self.stands == Stands::AmongTheThree {
            return self.checked.check();
        }
        self.checked.check_by_final_range()?;
        let moved = crate::r#move::raft_checks(&self.checked.records).verdict();
        moved.map_err(|why| format!("seed {}: {why}", self.checked.seed))?;
        self.checked.no_vote_after_a_loss()
    }

    /// Whether the node that lost its power waits from its next start on: it says so, takes no step in any
    /// range, and writes no `NODE`.
    ///
    /// # Errors
    ///
    /// What it did instead.
    // D-309
    pub fn silent(&self) -> Result<(), String> {
        let (seed, lost) = (self.checked.seed, self.lost);
        let at = Some(node_of_server(lost));
        let after = self.checked.records[self.alone.0..].iter();
        let mut waits = false;
        for record in after.filter(|record| record.node == at) {
            waits |= matches!(record.event, TraceEvent::NodeIs { does: "waits", .. });
            let did = format!("{:?}", record.event);
            if did.starts_with("Raft") || did.starts_with("NodeWritten") {
                return Err(format!(
                    "seed {seed}: node {lost} found nothing on its disk, and did this: {did}"
                ));
            }
        }
        if waits {
            return Ok(());
        }
        Err(format!(
            "seed {seed}: node {lost} does not say that it waits"
        ))
    }

    /// The records while the node that came back and the one that was cut off were alone.
    fn while_alone(&self) -> &[TraceRecord] {
        &self.checked.records[self.alone.0..self.alone.1]
    }

    /// The ranges that elected a leader while those two were alone. Each took the vote of both, the
    /// one of the node that came back among them. A node beyond the three holds one range alone, and the
    /// others elect without it.
    #[must_use]
    pub fn elected(&self) -> BTreeSet<u64> {
        let holds = |range| self.stands == Stands::AmongTheThree || range == self.range;
        let leaders = self
            .while_alone()
            .iter()
            .filter_map(|record| match record.event {
                TraceEvent::RaftLeader { server, range, .. }
                    if server != self.away && holds(range) =>
                {
                    Some(range)
                }
                _ => None,
            });
        leaders.collect()
    }

    /// What the check of the clients' history finds: an answer that no order of the operations explains,
    /// since a write that a client was told is done has gone. A search that ran out of its budget has
    /// found nothing.
    ///
    /// An operation without an answer may have taken effect or not, and stays open. One that the trace
    /// shows no server ever proposed had no effect, and is left out. A sweep also closes an open one at
    /// the apply of its entry, which it knows by the entry's range, index and term. Where two leaders led
    /// one term these name two entries, and an operation is closed by another one's, even before it was
    /// asked for. So the applies are not looked at here.
    #[must_use]
    pub fn lost_write(&self) -> Option<String> {
        let of_a_client = |record: &&TraceRecord| {
            matches!(
                record.event,
                TraceEvent::ClientInvoke { .. }
                    | TraceEvent::ClientSend { .. }
                    | TraceEvent::RaftProposed { .. }
                    | TraceEvent::ClientReturn { .. }
            )
        };
        let told = self.checked.records.iter().filter(of_a_client).cloned();
        let history = History::from_trace(&told.collect::<Vec<_>>());
        let violation = lin::check(&history).err()?;
        (!violation.exhausted).then(|| violation.to_string())
    }

    /// What the check of the elections finds: two leaders in one term of one range.
    #[must_use]
    pub fn two_leaders(&self) -> Option<String> {
        election_safety(crate::traced(&self.checked.records)).err()
    }

    /// The last entry of the range that the node had appended before the shape's loss of power.
    #[must_use]
    pub fn held(&self) -> u64 {
        let of = |record: &TraceRecord| match record.event {
            TraceEvent::RaftAppend {
                server,
                range,
                index,
                ..
            } if (server, range) == (self.lost, self.range) => Some(index),
            _ => None,
        };
        let before = &self.checked.records[..self.alone.0];
        before.iter().filter_map(of).max().unwrap_or(0)
    }

    /// For each start of the node that lost its power, the last entry of the range that it
    /// recovered, where it recovered any.
    #[must_use]
    pub fn recovered(&self) -> Vec<u64> {
        let of = |record: &TraceRecord| match record.event {
            TraceEvent::RaftRecovered {
                server,
                range,
                last_index,
                ..
            } if (server, range) == (self.lost, self.range) => Some(last_index),
            _ => None,
        };
        self.checked.records.iter().filter_map(of).collect()
    }
}

/// The configuration of every start of this shape, the one on the other disk too.
fn server_config(id: u64) -> ServerConfig {
    ranges::server_config(
        id,
        Variants::default(),
        NodeVariants::correct(),
        RangeVariants::correct(),
    )
}

/// An operator registers node 4 and moves `range` to it from node 3. What the network swallows it asks
/// for again. It ends once meta says that the range is on node 4.
async fn moves_beyond<E: Environment>(env: E, range: u64, knows: Knows) -> io::Result<()> {
    let roots = (1..=NODES).map(|id| (ServerId(id), raft::server_addr(id)));
    let at = raft::admin_addr(1);
    let (own, roots) = (env.clone(), roots.collect());
    let (from, to) = (ServerId(NODES), ServerId(BEYOND));
    let there = raft::server_addr(BEYOND);
    // D-327: among nodes that know who they are, range 0 holds the name of each. No packet of
    // theirs goes to an address, and the operator itself has to know where node 4 is.
    let (mut driver, on_record) = match knows {
        Knows::Nothing => {
            let driver = MoveDriver::bind(own, at, OPERATOR, roots, ANSWER).await?;
            (driver, there)
        }
        Knows::Itself(_) => {
            let driver = MoveDriver::bind_named(own, at, OPERATOR, roots, ANSWER).await?;
            (driver.with_places([(to, there)].into()), name(to))
        }
    };
    while !driver.register_node(to, on_record).await? {}
    let hosted = ranges::ranges();
    let first = hosted.iter().find(|held| held.id.0 == range);
    let key = first.expect("a user range").start.clone();
    loop {
        let Some(held) = driver.range_for_key(key.clone()).await? else {
            continue;
        };
        if held.voters.contains(&to) {
            return Ok(());
        }
        let began = driver.begin(&held, from, to, movement::PATIENCE).await?;
        if let MoveStart::Started(mut attempt) = began {
            while driver.poll(&mut attempt).await? == RebalancePhase::Began {
                env.clock().sleep(SLICE).await;
            }
        }
    }
}

/// The run while it is driven.
struct Stage {
    sim: Sim,
    knows: Knows,
    dice: Pcg32,
    /// How many nodes there are: the three, and node 4 where the shape needs one beyond them.
    nodes: u64,
    /// Who is no server: the clients, and the operator where there is one. A node that is cut off is cut
    /// off from them too.
    others: Vec<NodeId>,
    stats: SharedStats,
    isolations: Vec<(u64, Instant, Instant)>,
    /// The node that is cut off now, and since when.
    cut: Option<(u64, Instant)>,
}

impl Stage {
    fn new(seed: u64, stands: Stands, knows: Knows) -> Self {
        let nodes = match stands {
            Stands::AmongTheThree => NODES,
            Stands::Beyond => BEYOND,
        };
        let whole = Schedule {
            warmup: WARMUP + 2 * WRITES + ALONE + SETTLE,
            faults: Vec::new(),
            gaps: Vec::new(),
            settle: Duration::ZERO,
        };
        let config = ranges::config(seed, &whole);
        let mut sim = Sim::with_panic_decoder(config, &ananke_shard::frame::studio);
        for id in 1..=nodes {
            assert_eq!(sim.add_node(), node_of_server(id));
        }
        let others = (0..CLIENTS).map(|_| sim.add_node()).collect();
        let stage = Self {
            sim,
            knows,
            dice: moirae_sched::stream(seed, "disks"),
            nodes,
            others,
            stats: SharedStats::default(),
            isolations: Vec::new(),
            cut: None,
        };
        (1..=nodes).for_each(|id| stage.starts(id, true));
        for (n, &at) in (1..).zip(&stage.others) {
            let env = stage.sim.env(at);
            let (inner, stats) = (env.clone(), stage.stats.clone());
            let correct = RangeVariants::correct();
            if knows == Knows::Nothing {
                let client = raft::client_on(Cluster::Node, inner, n, nodes, stats, correct);
                env.spawn("client", client);
                continue;
            }
            env.spawn("client", async move {
                let bound = inner.net().bind(raft::client_addr(n)).await;
                let sock = Named::client(inner.clone(), bound.expect("a socket"));
                let node = Cluster::Node;
                let (keys, cache) = (node.client_keys(), node.initial_cache(n));
                let (at, all) = ((inner, sock), (n, nodes));
                raft::client_at(node, at, all, stats, correct, keys, cache, None).await;
            });
        }
        stage
    }

    /// `id`'s process starts on the disk that the node has.
    fn start(&self, id: u64) {
        self.starts(id, false);
    }

    /// [`Self::start`]. The `first` one of a node that knows who it is finds what an `init` leaves.
    fn starts(&self, id: u64, first: bool) {
        let env = self.sim.env(node_of_server(id));
        let inner = env.clone();
        let Knows::Itself(rules) = self.knows else {
            env.spawn("node", async move {
                let _ = ananke_shard::server::run(inner, server_config(id)).await;
            });
            return;
        };
        env.spawn("node", async move {
            let config = server_config(id);
            if first {
                let made = crate::identity::found(inner.clone(), &config).await;
                made.unwrap_or_else(|why| panic!("node {id} is not founded: {why}"));
            }
            let founding = crate::identity::FOUNDING;
            crate::identity::founder(inner, config, founding, rules).await;
        });
    }

    /// A time from `least` on, as long again at most.
    fn at_least(&mut self, least: Duration) -> Duration {
        let millis = u64::try_from(least.as_millis()).expect("small");
        least + Duration::from_millis(self.dice.below(millis + 1))
    }

    /// Cuts `id` off from everybody. Whoever was cut off before is back.
    fn cut_off(&mut self, id: u64) {
        self.heal();
        let side = [node_of_server(id)];
        let nodes = (1..=self.nodes).map(node_of_server);
        let rest = nodes.chain(self.others.iter().copied());
        let rest: Vec<NodeId> = rest.filter(|node| !side.contains(node)).collect();
        self.sim.partition(&side, &rest);
        self.cut = Some((id, self.sim.now()));
    }

    /// Whoever is cut off is back.
    fn heal(&mut self) {
        if let Some((id, since)) = self.cut.take() {
            self.sim.heal();
            self.isolations.push((id, since, self.sim.now()));
        }
    }

    /// Runs until `range` has a leader other than `old`, and says which.
    fn next_leader(&mut self, range: u64, old: u64) -> u64 {
        let mut from = self.sim.trace_len();
        let mut waited = Duration::ZERO;
        while waited < PATIENCE {
            self.sim.run_for(SLICE);
            waited += SLICE;
            let records = self.sim.trace_from(from);
            from += records.len();
            let elected = records.iter().rev().find_map(|record| match record.event {
                TraceEvent::RaftLeader {
                    server, range: of, ..
                } if of == range && server != old => Some(server),
                _ => None,
            });
            if let Some(server) = elected {
                return server;
            }
        }
        let seed = self.sim.seed();
        panic!("seed {seed}: nobody but {old} leads range {range} after {PATIENCE:?}");
    }

    /// `range` moves from node 3 to node 4, and one of its three new nodes leads it.
    fn move_beyond(&mut self, range: u64) {
        let operator = self.sim.add_node();
        self.others.push(operator);
        let (env, seed, knows) = (self.sim.env(operator), self.sim.seed(), self.knows);
        let there = Arc::new(Mutex::new(false));
        let arrived = there.clone();
        env.clone().spawn("operator", async move {
            let moved = moves_beyond(env, range, knows).await;
            moved.unwrap_or_else(|why| panic!("seed {seed}: the move of range {range}: {why}"));
            *arrived.lock().expect("nobody panicked") = true;
        });
        let mut waited = Duration::ZERO;
        while !*there.lock().expect("the operator did not panic") {
            assert!(
                waited < MOVES,
                "seed {seed}: range {range} is not on node {BEYOND} after {MOVES:?}"
            );
            self.sim.run_for(SLICE);
            waited += SLICE;
        }
        if raft::leader_of_range(&self.sim, range) == NODES {
            self.next_leader(range, NODES);
        }
        self.sim.run_for(WRITES);
    }

    /// Cuts one node of `range` off, and leaves the two others with a leader. Says who is cut off,
    /// who goes away next and who loses its power.
    fn cast(&mut self, range: u64, stands: Stands) -> (u64, u64, u64) {
        let leader = raft::leader_of_range(&self.sim, range);
        if stands == Stands::AmongTheThree {
            self.cut_off(leader);
            let away = self.next_leader(range, leader);
            return (leader, away, (1..=NODES).sum::<u64>() - leader - away);
        }
        // Nodes 1 and 2 hold the range beside node 4. Where node 4 leads it, nobody has to be elected.
        let behind = if leader == BEYOND {
            1 + self.dice.below(2)
        } else {
            leader
        };
        self.cut_off(behind);
        if behind == leader {
            self.next_leader(range, behind);
        }
        (behind, 3 - behind, BEYOND)
    }
}

/// Runs the shape on `seed` with today's nodes, for a node that `stands` where it says, with the disk that
/// `finds` says for it once it has lost its power.
///
/// # Panics
///
/// If a step of the shape does not happen. The message names the seed.
#[must_use]
pub fn run(seed: u64, stands: Stands, finds: Finds) -> Report {
    run_as(seed, stands, finds, Knows::Nothing)
}

/// [`run`] with nodes that each know of themselves what `knows` says.
///
/// # Panics
///
/// As [`run`].
// D-309
#[must_use]
pub fn run_as(seed: u64, stands: Stands, finds: Finds, knows: Knows) -> Report {
    let mut stage = Stage::new(seed, stands, knows);
    let range = FIRST_RANGE + stage.dice.below(RANGES);
    stage.sim.run_for(WARMUP);
    if stands == Stands::Beyond {
        stage.move_beyond(range);
    }
    let copies: Vec<Disk> = match finds {
        Finds::AnOlderCopy => {
            let every = 1..=stage.nodes;
            every.map(|id| copy_of(&mut stage, id)).collect()
        }
        Finds::ItsOwn | Finds::Nothing => Vec::new(),
    };

    let (behind, away, lost) = stage.cast(range, stands);
    let writes = stage.at_least(WRITES);
    stage.sim.run_for(writes);

    let at = node_of_server(lost);
    stage.sim.crash(at);
    let own = stage.sim.take_disk(at);
    let disk = match finds {
        Finds::ItsOwn => own,
        Finds::Nothing => Disk::empty(),
        Finds::AnOlderCopy => copies[usize::try_from(lost - 1).expect("small")].clone(),
    };
    stage.sim.put_disk(at, disk);
    let crashes = stage.dice.below(2) == 0;
    if crashes {
        stage.heal();
        stage.sim.crash(node_of_server(away));
    } else {
        stage.cut_off(away);
    }
    let down = DOWN.0 + stage.dice.below(DOWN.1 - DOWN.0 + 1);
    stage.sim.run_for(Duration::from_millis(down));
    let from = stage.sim.trace_len();
    stage.sim.restart(at);
    stage.start(lost);
    stage.sim.run_for(ALONE);
    let to = stage.sim.trace_len();

    if crashes {
        stage.sim.restart(node_of_server(away));
        stage.start(away);
    }
    stage.heal();
    let last_heal = stage.sim.now();
    stage.sim.run_for(SETTLE);
    let stopped = crate::lean::over_the_cap(&stage.sim, ranges::TRACE_CAP);
    let records = stage.sim.trace();
    let clients = stage.stats.lock().expect("no client panicked").clone();
    let mut checked = raft::Report::over_a_run(Run {
        seed,
        variants: Variants::default(),
        policy: stage.sim.policy(),
        header: stage.sim.run_header(),
        last_heal,
        ended: stage.sim.now(),
        isolations: stage.isolations,
        history: History::from_trace(&records),
        clients,
        ranges: (0..HOSTED).collect(),
        key_range: ranges::range_of_key,
        stopped,
        records: records.into(),
    });
    checked.cluster = Cluster::Node;
    Report {
        stands,
        finds,
        range,
        behind,
        lost,
        away,
        alone: (from, to),
        checked,
    }
}

/// `id` loses its power and starts again on its own disk. A copy of that disk.
fn copy_of(stage: &mut Stage, id: u64) -> Disk {
    let at = node_of_server(id);
    stage.sim.crash(at);
    let disk = stage.sim.take_disk(at);
    stage.sim.put_disk(at, disk.clone());
    stage.sim.run_for(Duration::from_millis(DOWN.0));
    stage.sim.restart(at);
    stage.start(id);
    stage.sim.run_for(WARMUP);
    disk
}
