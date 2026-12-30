//! Three nodes found a cluster over the wire, once ([`run`], ananke#43): the founding of
//! [`ananke_shard::identity::founding`] with packets that are lost, late and doubled, with a mishap at
//! some moment, and with more than one machine for a number of the three.
//!
//! A *person* types `init` at a first node and reads what it is told. It types again only
//! where the node there is blank, or where a disk was lost and nothing comes of it. It gives a founding
//! up only where the disk that drew it was lost, but in [`Mishap::WrongWord`].
//!
//! What each run has to show ([`Report::check`]):
//! - No disk leaves a cluster that has a member and names this disk in its list, unless a person has given
//!   that cluster up.
//! - All members of a cluster have one list, and no node ends on its own disk.
//! - No two clusters have two living members each. Only six disks are enough for two that share none.
//! - With one machine for each number: a cluster has two living members at the end, and all three where
//!   no disk was lost. Else that, or each first node says for whom it waits.
// D-309

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::sim::{Disk, FsFaults, NetFaults, Sim, SimConfig, TraceRecord};
use ananke_env::{Clock, Either, Environment, Network, NodeId, TraceEvent, race};
use ananke_raft::ServerId;
use ananke_raft::core::Variants;
use ananke_shard::identity::head::{Here, Is, Kind, ask};
use ananke_shard::identity::{Asked, Named, Order, Standing, Told, Variant};
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::server::ServerConfig;
use ananke_shard::variant::NodeVariants;

use crate::raft::server_addr;
use crate::ranges;

/// How long a run goes on at most, and after its end.
const LONGEST: u64 = 300;
const AFTER: Duration = Duration::from_secs(5);
/// Within how many milliseconds of the order the mishap comes.
const MOMENTS: u64 = 9_000;
/// How long a person who hears nothing waits before asking, and how long before typing again.
const QUIET: Duration = Duration::from_secs(3);
const PATIENCE: Duration = Duration::from_secs(30);

/// The machines: which number each one's file has.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Shape {
    /// One for each number.
    Three,
    /// Two as node 1.
    TwoFirsts,
    /// Two as node 1 and two as node 2. The second of each knows the other second one.
    TwoOfTwo,
}

/// What goes wrong besides the network.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mishap {
    /// Nothing.
    None,
    /// A second person types `init` at each node.
    SecondInit,
    /// A machine loses its power, and comes back.
    Crash,
    /// It comes back with an empty disk.
    DiskLost,
    /// The same, and each person gives up whatever founding a node names, also one whose first node lives.
    WrongWord,
    /// Node 1 loses its power directly behind the write of the list.
    AfterTheList,
    /// The first member loses it directly behind that write. With two machines as node 1 it is away for
    /// longer than the others wait for a silent first node.
    AfterMember,
}

impl Mishap {
    fn loses_a_disk(self) -> bool {
        matches!(self, Mishap::DiskLost | Mishap::WrongWord)
    }
}

/// The foundings that a lost disk had drawn.
type Gone = Arc<Mutex<BTreeSet<u64>>>;

/// One write of `NODE`: the cluster, the store, whether it says `member`, and the stores of the list.
type Wrote = (u64, u64, bool, Vec<u64>);

/// What a run has shown.
#[derive(Debug)]
pub struct Report {
    /// The run's seed.
    pub seed: u64,
    shape: Shape,
    mishap: Mishap,
    /// What each disk had in `NODE`, in order: its cluster, store, whether a member, and the list.
    disks: BTreeMap<(usize, u32), Vec<Wrote>>,
    /// The disks that are there at the end.
    living: BTreeSet<(usize, u32)>,
    ends: Vec<String>,
    /// The last word to each person who typed at a first node, with that machine.
    told: Vec<(usize, Option<Told>)>,
    /// How many orders nodes took.
    pub orders: usize,
    /// The foundings that persons gave up, and those that the lost disk had drawn.
    given_up: BTreeSet<u64>,
    gone: BTreeSet<u64>,
}

impl Report {
    /// The clusters with at least one member, and their members that still live.
    #[must_use]
    pub fn clusters(&self) -> BTreeMap<u64, usize> {
        let mut of = BTreeMap::new();
        for (disk, wrote) in &self.disks {
            for (cluster, ..) in wrote.iter().filter(|(.., member, _)| *member) {
                let there: &mut BTreeSet<usize> = of.entry(*cluster).or_default();
                if self.living.contains(disk) {
                    there.insert(disk.0);
                }
            }
        }
        of.into_iter()
            .map(|(of, there)| (of, there.len()))
            .collect()
    }

    /// Whether a person gave a founding up, and whether each of these had lost its first node.
    #[must_use]
    pub fn gave_up(&self) -> Option<bool> {
        (!self.given_up.is_empty()).then(|| self.given_up.is_subset(&self.gone))
    }

    /// Whether this run needs nothing more.
    fn ended(&self) -> bool {
        let all = if self.mishap.loses_a_disk() { 2 } else { 3 };
        self.clusters().values().any(|living| *living >= all)
    }

    /// The rules of the head of this file.
    ///
    /// # Errors
    ///
    /// The first that does not hold.
    pub fn check(&self) -> Result<(), String> {
        let mut lists: BTreeMap<u64, &Vec<u64>> = BTreeMap::new();
        for (cluster, _, member, list) in self.disks.values().flatten() {
            if *member
                && lists
                    .insert(*cluster, list)
                    .is_some_and(|other| other != list)
            {
                return Err(format!("cluster {cluster:x} has members with two lists"));
            }
        }
        for (disk, wrote) in &self.disks {
            for (at, (cluster, store, ..)) in wrote.iter().enumerate() {
                let named = lists.get(cluster).is_some_and(|list| list.contains(store));
                let stays = named && !self.given_up.contains(cluster);
                if stays && wrote[at..].iter().any(|(later, ..)| later != cluster) {
                    let which = format!("machine {} with cluster {cluster:x}", disk.0);
                    return Err(format!(
                        "a disk has left a cluster that has a member: {which}"
                    ));
                }
            }
        }
        if let Some(why) = self.ends.first() {
            return Err(format!("a node ends on its own disk: {why}"));
        }
        let clusters = self.clusters();
        let six = self.shape == Shape::TwoOfTwo && self.mishap.loses_a_disk();
        if !six && clusters.values().filter(|living| **living >= 2).count() > 1 {
            return Err(format!("two clusters with two members each: {clusters:x?}"));
        }
        let says = |told: &Option<Told>| match told {
            Some(Told::Waits(one, _)) => *one != 0,
            Some(Told::Held(..) | Told::Member(..)) => true,
            _ => false,
        };
        let waits = self.shape != Shape::Three && {
            let firsts: BTreeSet<usize> = self.told.iter().map(|(at, _)| *at).collect();
            let said = |first: usize| {
                let mut words = self.told.iter().filter(|(at, _)| *at == first);
                words.any(|(_, told)| says(told))
            };
            firsts.into_iter().all(said)
        };
        if !self.ended() && !waits {
            let what = format!("clusters {clusters:x?}, told {:?}", self.told);
            return Err(format!(
                "no cluster, and nobody says for whom it waits: {what}"
            ));
        }
        Ok(())
    }
}

struct Machine {
    config: ServerConfig,
    node: NodeId,
    disk: u32,
}

fn machines(sim: &mut Sim, shape: Shape) -> Vec<Machine> {
    // The number and the copy of each machine: the second one of a number has the address 10 higher.
    let of: &[(u64, u64)] = match shape {
        Shape::Three => &[(1, 0), (2, 0), (3, 0)],
        Shape::TwoFirsts => &[(1, 0), (2, 0), (3, 0), (1, 10)],
        Shape::TwoOfTwo => &[(1, 0), (2, 0), (3, 0), (1, 10), (2, 10)],
    };
    let of = of.iter().map(|&(id, copy)| {
        let mut config = ranges::server_config(
            id,
            Variants::default(),
            NodeVariants::correct(),
            RangeVariants::correct(),
        );
        config.listen = server_addr(id + copy);
        for (other, at) in &mut config.servers {
            // The third machine is one for both.
            let theirs = copy != 0 && (other.0 == id || (other.0 == 2 && shape == Shape::TwoOfTwo));
            if theirs {
                *at = server_addr(other.0 + copy);
            }
        }
        Machine {
            config,
            node: sim.add_node(),
            disk: 0,
        }
    });
    of.collect()
}

fn start(sim: &Sim, machine: &Machine, rules: Variant) {
    let (env, config) = (sim.env(machine.node), machine.config.clone());
    env.clone()
        .spawn("node", crate::identity::founder(env, config, rules));
}

/// Types `init` at the first node whose place is `to`, until it is a member or refuses for good. Where a
/// disk is lost it knows which foundings are `gone` with it, but in [`Mishap::WrongWord`].
async fn person<E: Environment>(
    env: E,
    from: SocketAddr,
    to: SocketAddr,
    (mishap, gone): (Mishap, Gone),
    last: Arc<Mutex<Option<Told>>>,
) {
    let again = mishap.loses_a_disk();
    let gives_up = |cluster: &u64| match mishap {
        Mishap::DiskLost => gone.lock().expect("no person panics").contains(cluster),
        _ => mishap == Mishap::WrongWord,
    };
    let Ok(sock) = env.net().bind(from).await else {
        return;
    };
    let sock = Named::client(env.clone(), sock);
    let mut asked = Asked {
        order: Order::Init,
        give_up: None,
    };
    loop {
        let _ = sock.say(to, Kind::Order, 0, &asked.encode()).await;
        let typed = env.clock().now();
        let mut quiet = typed + QUIET;
        // It reads until it has to type again.
        loop {
            let packet = pin!(sock.next());
            let clock = pin!(env.clock().sleep_until(quiet));
            let taken = match race(&env, packet, clock).await {
                Either::Left(Ok(taken)) => taken,
                Either::Left(Err(_)) => return,
                Either::Right(()) => {
                    let _ = sock.say(to, Kind::Ask, 0, &ask(7)).await;
                    quiet = env.clock().now() + QUIET;
                    if again && env.clock().now().duration_since(typed) > PATIENCE {
                        break;
                    }
                    continue;
                }
            };
            let kind = taken.head.as_ref().map(|head| head.kind);
            if kind == Some(Kind::Here) {
                match Here::decode(&taken.body).map(|here| here.is) {
                    Some(Is::Blank) => break,
                    Some(Is::Stands(Standing::Member)) => return,
                    _ => continue,
                }
            }
            let Some(told) = Told::decode(&taken.body).filter(|_| kind == Some(Kind::Told)) else {
                continue;
            };
            *last.lock().expect("no person panics") = Some(told.clone());
            quiet = env.clock().now() + QUIET;
            match told {
                Told::Member(..) => return,
                Told::Held(_, cluster) if gives_up(&cluster) => {
                    asked.give_up = Some(cluster);
                    break;
                }
                Told::Founds(_) | Told::Waits(..) => {}
                _ => {
                    env.clock().sleep(QUIET).await;
                    break;
                }
            }
            if again && env.clock().now().duration_since(typed) > PATIENCE {
                break;
            }
        }
    }
}

/// The founding of `seed` with `rules` in every node.
#[must_use]
pub fn run(seed: u64, shape: Shape, mishap: Mishap, rules: Variant) -> Report {
    let mut config = SimConfig::new(seed);
    config.net = NetFaults {
        p_drop: 0.1,
        p_duplicate: 0.1,
        delay_min: Duration::from_millis(1),
        delay_max: Duration::from_millis(1_500),
        ..config.net
    };
    // Each call of the disk takes its time, so a loss of power can come between any two of them.
    config.fs = FsFaults {
        latency_min: Duration::from_micros(200),
        latency_max: Duration::from_millis(2),
        ..config.fs
    };
    let mut sim = Sim::new(config);
    let mut machines = machines(&mut sim, shape);
    let people = sim.add_node();
    for machine in &machines {
        start(&sim, machine, rules);
    }
    sim.run_for(Duration::from_millis(100));
    let mut told = Vec::new();
    let gone = Gone::default();
    let types = |sim: &Sim, to: SocketAddr, from: u8| {
        let last = Arc::new(Mutex::new(None));
        let env = sim.env(people);
        let from = SocketAddr::from(([10, 0, 9, from], 7000));
        let knows = (mishap, gone.clone());
        let person = person(env.clone(), from, to, knows, last.clone());
        env.spawn("person", person);
        last
    };
    for (at, machine) in machines.iter().enumerate() {
        if machine.config.id == ServerId(1) {
            told.push((at, types(&sim, machine.config.listen, at as u8 + 1)));
        }
    }
    let mut draw = moirae_sched::stream(seed, "founding");
    let moment = Duration::from_millis(draw.below(MOMENTS));
    let mut which = usize::try_from(draw.below(machines.len() as u64)).expect("small");
    let mut down = Duration::from_millis(200 + draw.below(3_000));
    if shape == Shape::TwoFirsts && mishap == Mishap::AfterMember {
        down += Duration::from_secs(12);
    }
    let since = sim.now();
    match mishap {
        Mishap::AfterTheList | Mishap::AfterMember => {
            let mut from = sim.trace_len();
            'seen: while sim.now().duration_since(since) < Duration::from_secs(LONGEST) {
                sim.run_for(Duration::from_micros(50));
                let records = sim.trace_from(from);
                from = sim.trace_len();
                for record in &records {
                    let TraceEvent::NodeWritten { state, known, .. } = &record.event else {
                        continue;
                    };
                    let it = match mishap {
                        Mishap::AfterMember => *state == "member",
                        _ => {
                            *state == "init"
                                && known.len() == 3
                                && record.node == Some(machines[0].node)
                        }
                    };
                    if it {
                        which = machines
                            .iter()
                            .position(|m| Some(m.node) == record.node)
                            .expect("one");
                        break 'seen;
                    }
                }
            }
        }
        _ => sim.run_for(moment),
    }
    match mishap {
        Mishap::None => {}
        Mishap::SecondInit => {
            for (at, machine) in machines.iter().enumerate() {
                let last = types(&sim, machine.config.listen, at as u8 + 100);
                if machine.config.id == ServerId(1) {
                    told.push((at, last));
                }
            }
        }
        _ => {
            sim.crash(machines[which].node);
            if mishap.loses_a_disk() {
                let _ = sim.take_disk(machines[which].node);
                sim.put_disk(machines[which].node, Disk::empty());
                machines[which].disk = 1;
                if machines[which].config.id == ServerId(1) {
                    let drew = |record: &TraceRecord| match &record.event {
                        TraceEvent::NodeWritten { cluster, .. } => Some(*cluster),
                        _ => None,
                    };
                    let its = Some(machines[which].node);
                    let records = sim.trace_from(0);
                    let of_it = records.iter().filter(|record| record.node == its);
                    let mut gone = gone.lock().expect("no person panics");
                    gone.extend(of_it.filter_map(drew));
                }
            }
            sim.run_for(down);
            start(&sim, &machines[which], rules);
        }
    }
    let lost_at = sim.now();
    let living = machines.iter().enumerate().map(|(at, m)| (at, m.disk));
    let mut report = Report {
        seed,
        shape,
        mishap,
        disks: BTreeMap::new(),
        living: living.collect(),
        ends: Vec::new(),
        told: Vec::new(),
        orders: 0,
        given_up: BTreeSet::new(),
        gone: gone.lock().expect("no person panics").clone(),
    };
    let mut seen = 0;
    let mut look = |sim: &Sim, report: &mut Report| {
        let fresh = sim.trace_from(seen);
        seen += fresh.len();
        reads(report, &fresh, &machines, (which, lost_at));
        let word = |(at, told): &(usize, Arc<Mutex<Option<Told>>>)| {
            (*at, told.lock().expect("no person panics").clone())
        };
        report.told = told.iter().map(word).collect();
    };
    loop {
        sim.run_for(Duration::from_secs(1));
        let long = sim.now().duration_since(since) > Duration::from_secs(LONGEST);
        look(&sim, &mut report);
        if report.ended() || long {
            sim.run_for(AFTER);
            look(&sim, &mut report);
            return report;
        }
    }
}

/// Puts what `records` say of the machines into `report`. The disk of machine `which` is its second one
/// from `lost_at` on, where the first was lost.
fn reads(
    report: &mut Report,
    records: &[TraceRecord],
    machines: &[Machine],
    (which, lost_at): (usize, ananke_env::Instant),
) {
    for record in records {
        let Some(at) = machines.iter().position(|m| Some(m.node) == record.node) else {
            continue;
        };
        let second = report.mishap.loses_a_disk() && at == which && record.at >= lost_at;
        match &record.event {
            TraceEvent::NodeWritten {
                cluster,
                store,
                state,
                stores,
                ..
            } => {
                let wrote = report.disks.entry((at, u32::from(second))).or_default();
                wrote.push((*cluster, *store, *state == "member", stores.clone()));
            }
            TraceEvent::NodeIs {
                found,
                does: "ends",
                ..
            } => {
                report.ends.push(format!("machine {at}: {found}"));
            }
            TraceEvent::NodeOrdered { gives_up, .. } => {
                report.orders += 1;
                report
                    .given_up
                    .extend(Some(*gives_up).filter(|cluster| *cluster != 0));
            }
            _ => {}
        }
    }
}
