//! Three nodes found a cluster over the wire, once ([`run`], ananke#43): the founding of
//! [`ananke_shard::identity::founding`] with packets that are lost, late and doubled, with a mishap at
//! some moment, and with more than one machine for a number of the three.
//!
//! A *person* types `init` at a first node and reads what it is told. It types again only
//! where the node there is blank, or where a disk was lost or a file corrected and nothing comes of it.
//! Where a first node has a new disk and each command there has ended, somebody types it once more.
//! It gives a founding up only where the disk that drew it was lost, but in [`Mishap::WrongWord`].
//!
//! What each run has to show ([`Report::check`]):
//! - No disk leaves a cluster that has a member and names this disk in its list, unless a person has given
//!   that cluster up.
//! - All members of a cluster have one list, each write of `NODE` is of the node that the machine's file has
//!   then, and no node ends on its own disk.
//! - No two clusters have two living members each. Only six disks are enough for two that share none.
//! - With one machine for each number: a cluster has two living members at the end, and all three where
//!   no disk was lost. Else that, or each first node says for whom it waits.
// D-309

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::sim::{Disk, FsFaults, NetFaults, Sim, SimConfig, TraceRecord};
use ananke_env::{Clock, Either, Environment, Instant, Network, NodeId, TraceEvent, race};
use ananke_raft::ServerId;
use ananke_raft::core::Variants;
use ananke_shard::identity::head::{Here, Is, Kind, ask};
use ananke_shard::identity::{Asked, Named, Order, Standing, Told, Variant};
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::server::ServerConfig;
use ananke_shard::variant::NodeVariants;

use crate::identity::FOUNDING;
use crate::raft::server_addr;
use crate::ranges;

/// How long a run goes on at most, and after its end.
const LONGEST: u64 = 300;
const AFTER: Duration = Duration::from_secs(5);
/// How soon a node that founds has to say again for whom it waits. It does so each second.
const SAYS: Duration = Duration::from_secs(10);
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
    /// The same at the first member, once its person has heard that it is one and before another node has.
    MemberLost,
    /// The same within 20 ms of the first member's write, with its words still on their way.
    LostAtMember,
    /// As [`Mishap::DiskLost`], and each person gives up whatever founding a node names, also one whose first
    /// node lives.
    WrongWord,
    /// Node 1 loses its power directly behind the write of the list.
    AfterTheList,
    /// The first member loses it directly behind that write. With two machines as node 1 it is away for
    /// longer than the others wait for a silent first node.
    AfterMember,
    /// A machine loses it directly behind one of the founding's twelve writes, each seed behind another.
    AfterAWrite,
    /// Behind one of the writes that come before the first member, a person corrects `[cluster]` in the
    /// three files, one after another, and types `init` again.
    Corrected,
    /// Behind one of these writes or behind the first member's, a person gives nodes 2 and 3 each other's
    /// number, and types `init` again. Where there is a member, both get their own number back.
    Exchanged,
}

impl Mishap {
    fn loses_a_disk(self) -> bool {
        matches!(
            self,
            Mishap::DiskLost | Mishap::MemberLost | Mishap::LostAtMember | Mishap::WrongWord
        )
    }

    /// Whether a person has a reason to type `init` again.
    fn needs_another_order(self) -> bool {
        self.loses_a_disk() || matches!(self, Mishap::Corrected | Mishap::Exchanged)
    }

    /// Behind which of the founding's writes it comes, where the seed says that.
    fn behind(self, seed: u64) -> Option<u64> {
        match self {
            Mishap::AfterAWrite => Some(seed % WRITES + 1),
            Mishap::Corrected => Some(seed % (WRITES - 3) + 1),
            Mishap::Exchanged => Some(seed % (WRITES - 2) + 1),
            _ => None,
        }
    }
}

/// What a founding writes: at each node its place in the cluster, the list, the engine and `member`. The
/// three `member` are the last ones, since the first of them needs all the others.
const WRITES: u64 = 12;
/// Within how many microseconds of the first write into an engine the power goes. The engine is whole
/// after about a third of them, and the write of `NODE` behind it ends with the last.
const MAKING: u64 = 14_000;
/// The digest of `[cluster]` once a person has corrected it.
const CORRECTED: u32 = 0x5c6d_7e8f;
/// The longest that a packet is under way.
const LATEST: Duration = Duration::from_millis(1_500);
/// How long a person needs to see that the numbers were right before.
const WRONG: Duration = Duration::from_secs(10);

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
    /// What a machine wrote as a node that is not the one of its file.
    others: Vec<String>,
    /// The last word to each person who typed at a first node, with that machine.
    told: Vec<(usize, Option<Told>)>,
    /// How many orders nodes took.
    pub orders: usize,
    /// How often an order was refused since another node's file has another `[cluster]`.
    pub differ: usize,
    /// The foundings that persons gave up, and those that the lost disk had drawn.
    given_up: BTreeSet<u64>,
    gone: BTreeSet<u64>,
    /// Those that were begun with the `[cluster]` that a person then corrected.
    old: BTreeSet<u64>,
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

    /// Whether at each first node somebody has heard last for whom it waits, or that it is a member.
    fn waits(&self) -> bool {
        let says = |told: &Option<Told>| match told {
            Some(Told::Waits(one, _)) => *one != 0,
            Some(Told::Held(..) | Told::Member(..)) => true,
            _ => false,
        };
        let firsts: BTreeSet<usize> = self.told.iter().map(|(at, _)| *at).collect();
        let said = |first: usize| {
            let mut words = self.told.iter().filter(|(at, _)| *at == first);
            words.any(|(_, told)| says(told))
        };
        firsts.into_iter().all(said)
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
                // A person's word can take away who has the list alone, and never a member.
                let member = wrote[at].2;
                let stays = named && (member || !self.given_up.contains(cluster));
                if stays && wrote[at..].iter().any(|(later, ..)| later != cluster) {
                    let which = format!("machine {} with cluster {cluster:x}", disk.0);
                    return Err(format!(
                        "a disk has left a cluster that has a member: {which}"
                    ));
                }
            }
        }
        if let Some(why) = self.others.first() {
            return Err(format!("a node writes as another one: {why}"));
        }
        if let Some(why) = self.ends.first() {
            return Err(format!("a node ends on its own disk: {why}"));
        }
        let clusters = self.clusters();
        if let Some(old) = clusters.keys().find(|cluster| self.old.contains(cluster)) {
            return Err(format!(
                "a founding went on under another `[cluster]`: {old:x}"
            ));
        }
        let six = self.shape == Shape::TwoOfTwo && self.mishap.loses_a_disk();
        if !six && clusters.values().filter(|living| **living >= 2).count() > 1 {
            return Err(format!("two clusters with two members each: {clusters:x?}"));
        }
        if !self.ended() && (self.shape == Shape::Three || !self.waits()) {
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
    /// The digest of the `[cluster]` in its file.
    founding: u32,
    node: NodeId,
    disk: u32,
    /// Which node its file has said that it is, each from a time on.
    was: Vec<(Instant, u64)>,
}

impl Machine {
    /// Which node its file said that it is at `then`.
    fn at(&self, then: Instant) -> u64 {
        let was = self.was.iter().rev().find(|(since, _)| *since <= then);
        was.map_or(self.config.id.0, |(_, node)| *node)
    }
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
            founding: FOUNDING,
            node: sim.add_node(),
            disk: 0,
            was: vec![(sim.now(), id)],
        }
    });
    of.collect()
}

fn start(sim: &Sim, machine: &Machine, rules: Variant) {
    let (env, config) = (sim.env(machine.node), machine.config.clone());
    let founder = crate::identity::founder(env.clone(), config, machine.founding, rules);
    env.spawn("node", founder);
}

/// Machines 1 and 2 get each other's file, and so each other's number and address.
fn exchange(sim: &mut Sim, machines: &mut [Machine], down: Duration, rules: Variant) {
    let [_, one, other, ..] = machines else {
        return;
    };
    sim.crash(one.node);
    sim.crash(other.node);
    sim.run_for(down);
    std::mem::swap(&mut one.config, &mut other.config);
    for machine in [one, other] {
        machine.was.push((sim.now(), machine.config.id.0));
        start(sim, machine, rules);
    }
}

/// Which node the disk of `machine` says that it is, and in which state.
fn stands(sim: &Sim, machine: &Machine) -> Option<(u64, &'static str)> {
    let records = sim.trace_from(0);
    let mut of = (records.iter().rev()).filter(|record| record.node == Some(machine.node));
    of.find_map(|record| match &record.event {
        TraceEvent::NodeWritten { node, state, .. } => Some((*node, *state)),
        _ => None,
    })
}

/// The foundings in what the machine of `node` has written, or in what any machine has.
fn foundings(sim: &Sim, node: Option<NodeId>) -> BTreeSet<u64> {
    let records = sim.trace_from(0);
    let of = records.iter();
    let of = of.filter(|record| node.is_none() || record.node == node);
    let of = of.filter_map(|record| match &record.event {
        TraceEvent::NodeWritten { cluster, .. } => Some(*cluster),
        _ => None,
    });
    of.collect()
}

/// Runs until `it` holds of a record, for [`LONGEST`] at most. The machine whose record that is.
fn until(
    sim: &mut Sim,
    machines: &[Machine],
    mut it: impl FnMut(usize, &TraceRecord) -> bool,
) -> Option<usize> {
    let (since, mut from) = (sim.now(), sim.trace_len());
    while sim.now().duration_since(since) < Duration::from_secs(LONGEST) {
        sim.run_for(Duration::from_micros(50));
        let records = sim.trace_from(from);
        from = sim.trace_len();
        for record in &records {
            let at = machines.iter().position(|m| Some(m.node) == record.node);
            if let Some(at) = at.filter(|at| it(*at, record)) {
                return Some(at);
            }
        }
    }
    None
}

/// Runs until the founding has done this many of its [`WRITES`], and into the making of an engine where
/// the last of them is one. The machine that did it.
fn behind(sim: &mut Sim, machines: &[Machine], writes: u64, within: u64) -> Option<usize> {
    // Whoever has written `NODE` and has not begun its engine since.
    let (mut left, mut open, mut engine) = (writes, BTreeSet::new(), false);
    let which = until(sim, machines, |at, record| {
        engine = match &record.event {
            TraceEvent::NodeWritten { state, .. } => {
                match *state {
                    "member" => open.remove(&at),
                    _ => open.insert(at),
                };
                false
            }
            TraceEvent::WalSynced { .. } if open.remove(&at) => true,
            _ => return false,
        };
        left -= 1;
        left == 0
    });
    if engine {
        sim.run_for(Duration::from_micros(within));
    }
    which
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
    let again = mishap.needs_another_order();
    let gives_up = |cluster: &u64| match mishap {
        Mishap::DiskLost | Mishap::MemberLost | Mishap::LostAtMember => {
            gone.lock().expect("no person panics").contains(cluster)
        }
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

/// A command that somebody has typed.
#[derive(Default)]
struct Typed {
    /// The last word that it was told.
    last: Arc<Mutex<Option<Told>>>,
    /// Whether it has ended.
    over: Arc<AtomicBool>,
}

/// Whether each command that was typed at machine `which` has ended.
fn is_silent(told: &[(usize, Typed)], which: usize) -> bool {
    let mut there = told.iter().filter(|(at, _)| *at == which);
    there.all(|(_, typed)| typed.over.load(Ordering::Relaxed))
}

/// The founding of `seed` with `rules` in every node.
#[must_use]
pub fn run(seed: u64, shape: Shape, mishap: Mishap, rules: Variant) -> Report {
    let mut config = SimConfig::new(seed);
    config.net = NetFaults {
        p_drop: 0.1,
        p_duplicate: 0.1,
        delay_min: Duration::from_millis(1),
        delay_max: LATEST,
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
        let typed = Typed::default();
        let env = sim.env(people);
        let from = SocketAddr::from(([10, 0, 9, from], 7000));
        let knows = (mishap, gone.clone());
        let person = person(env.clone(), from, to, knows, typed.last.clone());
        let over = typed.over.clone();
        env.spawn("person", async move {
            person.await;
            over.store(true, Ordering::Relaxed);
        });
        typed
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
    let within = draw.below(MAKING);
    let mut old = BTreeSet::new();
    let since = sim.now();
    let mut cut = None;
    match (mishap, mishap.behind(seed)) {
        (
            Mishap::AfterTheList | Mishap::AfterMember | Mishap::MemberLost | Mishap::LostAtMember,
            _,
        ) => {
            let it = |at: usize, record: &TraceRecord| match &record.event {
                TraceEvent::NodeWritten { state, known, .. } => match mishap {
                    Mishap::AfterMember | Mishap::MemberLost | Mishap::LostAtMember => {
                        *state == "member"
                    }
                    _ => *state == "init" && known.len() == 3 && at == 0,
                },
                _ => false,
            };
            which = until(&mut sim, &machines, it).unwrap_or(which);
            if mishap == Mishap::LostAtMember {
                sim.run_for(Duration::from_micros(draw.below(20_000)));
            }
            if mishap == Mishap::MemberLost {
                let member = machines[which].node;
                let others = machines.iter().map(|m| m.node);
                let others: Vec<NodeId> = others.filter(|node| *node != member).collect();
                sim.partition(&[member], &others);
                let written = sim.now();
                cut = Some(written);
                while !is_silent(&told, which)
                    && sim.now().duration_since(written) < Duration::from_secs(LONGEST)
                {
                    sim.run_for(Duration::from_millis(50));
                }
            }
        }
        (_, Some(writes)) => {
            which = behind(&mut sim, &machines, writes, within).unwrap_or(which);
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
        Mishap::Corrected => {
            old = foundings(&sim, None);
            for (at, machine) in machines.iter_mut().enumerate() {
                sim.crash(machine.node);
                sim.run_for(down);
                machine.founding = CORRECTED;
                start(&sim, machine, rules);
                if at == 0 {
                    told.push((at, types(&sim, machine.config.listen, 100)));
                }
            }
        }
        Mishap::Exchanged => {
            exchange(&mut sim, &mut machines, down, rules);
            told.push((0, types(&sim, machines[0].config.listen, 100)));
            sim.run_for(WRONG);
            // Node 1 can have become a member with the numbers of before, also by answers that were on their
            // way. Then it says so, and the two others say that their disks are each other's.
            let founded = stands(&sim, &machines[0]).is_some_and(|(_, state)| state == "member");
            let another = |machine: &Machine| {
                stands(&sim, machine).is_some_and(|(node, _)| node != machine.config.id.0)
            };
            if founded && machines[1..].iter().any(another) {
                exchange(&mut sim, &mut machines, down, rules);
            }
        }
        _ => {
            sim.crash(machines[which].node);
            if mishap.loses_a_disk() {
                let _ = sim.take_disk(machines[which].node);
                sim.put_disk(machines[which].node, Disk::empty());
                machines[which].disk = 1;
                if machines[which].config.id == ServerId(1) {
                    let its = foundings(&sim, Some(machines[which].node));
                    gone.lock().expect("no person panics").extend(its);
                }
            }
            sim.run_for(down);
            if let Some(cut) = cut {
                // A word of that member from before the cut must not come after it.
                sim.run_for(LATEST.saturating_sub(sim.now().duration_since(cut)));
                sim.heal();
            }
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
        others: Vec::new(),
        told: Vec::new(),
        orders: 0,
        differ: 0,
        given_up: BTreeSet::new(),
        gone: gone.lock().expect("no person panics").clone(),
        old,
    };
    let mut seen = 0;
    let mut look = |sim: &Sim, told: &[(usize, Typed)], report: &mut Report| {
        let fresh = sim.trace_from(seen);
        seen += fresh.len();
        reads(report, &fresh, &machines, (which, lost_at));
        let word = |(at, typed): &(usize, Typed)| {
            (*at, typed.last.lock().expect("no person panics").clone())
        };
        report.told = told.iter().map(word).collect();
    };
    let to = &machines[which].config;
    let mut comes_back = mishap.loses_a_disk() && to.id == ServerId(1);
    loop {
        sim.run_for(Duration::from_secs(1));
        let long = sim.now().duration_since(since) > Duration::from_secs(LONGEST);
        look(&sim, &told, &mut report);
        // The last word of the old disk can come late, and end a command that waited at the new one.
        if comes_back && !report.ended() && is_silent(&told, which) {
            told.push((which, types(&sim, to.listen, 100)));
            comes_back = false;
        }
        if report.ended() || long {
            sim.run_for(AFTER);
            look(&sim, &told, &mut report);
            // An order can be taken at this very end, and `Founds` be overtaken by the word that follows it.
            // So a node has a moment to say again for whom it waits.
            let until = sim.now() + SAYS;
            while shape != Shape::Three && !report.ended() && !report.waits() && sim.now() < until {
                sim.run_for(Duration::from_secs(1));
                look(&sim, &told, &mut report);
            }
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
    (which, lost_at): (usize, Instant),
) {
    for record in records {
        let Some(at) = machines.iter().position(|m| Some(m.node) == record.node) else {
            continue;
        };
        let second = report.mishap.loses_a_disk() && at == which && record.at >= lost_at;
        match &record.event {
            TraceEvent::NodeWritten {
                node,
                cluster,
                store,
                state,
                stores,
                ..
            } => {
                let is = machines[at].at(record.at);
                if *node != is {
                    let what = format!("machine {at} is node {is}, and node {node} is a {state}");
                    report.others.push(what);
                }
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
            TraceEvent::NodeTold { told, .. } if *told == "another [cluster]" => report.differ += 1,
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

#[cfg(test)]
mod tests {
    use super::*;

    const LISTED: [u64; 3] = [11, 12, 13];

    /// Three machines, each with the cluster 5, the list, and then `member`.
    fn founded() -> Report {
        let wrote = |store| {
            let joins = |list: &[u64]| (5, store, false, list.to_vec());
            vec![
                joins(&[store]),
                joins(&LISTED),
                (5, store, true, LISTED.to_vec()),
            ]
        };
        let disks = |at: usize| ((at, 0), wrote(LISTED[at]));
        Report {
            seed: 0,
            shape: Shape::Three,
            mishap: Mishap::None,
            disks: (0..3).map(disks).collect(),
            living: (0..3).map(|at| (at, 0)).collect(),
            ends: Vec::new(),
            others: Vec::new(),
            told: Vec::new(),
            orders: 1,
            differ: 0,
            given_up: BTreeSet::new(),
            gone: BTreeSet::new(),
            old: BTreeSet::new(),
        }
    }

    /// Once a person has given the cluster up, a disk with its list may go, and a member may not.
    #[test]
    fn a_word_moves_who_has_the_list_and_no_member() {
        assert_eq!(founded().check(), Ok(()));
        let left = "a disk has left a cluster that has a member: machine 2 with cluster 5";
        for (member, gives_up, stays) in [
            (false, false, true),
            (false, true, false),
            (true, false, true),
            (true, true, true),
        ] {
            let mut report = founded();
            report.shape = Shape::TwoFirsts;
            report.given_up.extend(gives_up.then_some(5));
            let wrote = report.disks.get_mut(&(2, 0)).expect("machine 2");
            wrote.truncate(if member { 3 } else { 2 });
            wrote.push((6, 23, false, vec![23]));
            let goes = report.check().err();
            assert_eq!(
                goes.as_deref() == Some(left),
                stays,
                "{member}, {gives_up}: {goes:?}"
            );
        }
    }
}
