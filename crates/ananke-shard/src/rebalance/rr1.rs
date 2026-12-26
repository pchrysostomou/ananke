//! The reviewer's probes of the policy: clusters drawn at random, run to their end.
use std::collections::{BTreeMap, BTreeSet, HashSet, VecDeque};

use ananke_raft::ServerId;

use super::model::checked;
use super::{Action, NodeView, Pending, RangeView, Settings, View};
use crate::range::RangeId;

struct Draw(u64);

impl Draw {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n.max(1)
    }
    fn chance(&mut self, of_100: u64) -> bool {
        self.below(100) < of_100
    }
}

fn s(id: u64) -> ServerId {
    ServerId(id)
}

/// Replicas and leaders of each usable node.
fn usable(view: &View) -> BTreeMap<ServerId, (usize, usize)> {
    let mut out: BTreeMap<ServerId, (usize, usize)> = view
        .nodes
        .iter()
        .filter(|(_, n)| !n.draining && !n.reseeded)
        .map(|(id, _)| (*id, (0, 0)))
        .collect();
    for range in view.ranges.values() {
        for v in &range.voters {
            if let Some(load) = out.get_mut(v) {
                load.0 += 1;
            }
        }
        if let Some(load) = range.leader.and_then(|l| out.get_mut(&l)) {
            load.1 += 1;
        }
    }
    out
}

/// (least, most, inside the band) of the replicas and of the leaders.
fn shape(view: &View) -> [(usize, usize, bool); 2] {
    let loads = usable(view);
    let of = |all: Vec<usize>| {
        let n = all.len();
        let total: usize = all.iter().sum();
        let (least, most) = (
            all.iter().min().copied().unwrap_or(0),
            all.iter().max().copied().unwrap_or(0),
        );
        let fine = 9 * total <= 10 * least * n && 10 * most * n <= 11 * total;
        (least, most, fine)
    };
    [
        of(loads.values().map(|l| l.0).collect()),
        of(loads.values().map(|l| l.1).collect()),
    ]
}

/// What the rules would still allow at rest and what would help: a single move or transfer.
fn missed(view: &View, settings: &Settings) -> Vec<String> {
    let mut out = Vec::new();
    let loads = usable(view);
    for (id, r) in &view.ranges {
        let Some(leader) = r.leader else { continue };
        if id.get() < 2 || !r.live || r.pending.is_some() {
            continue;
        }
        let heir = r
            .voters
            .iter()
            .any(|v| *v != leader && view.nodes.get(v).is_some_and(|n| !n.reseeded));
        for (to, load) in &loads {
            if !r.voters.contains(to) && !r.leftovers.contains(to) {
                for from in &r.voters {
                    let can = *from != leader || (heir && settings.transfers > 0);
                    match loads.get(from) {
                        None if can => out.push(format!("leave {id} {from}>{to}")),
                        Some(f) if can && f.0 >= load.0 + 2 => {
                            out.push(format!("move {id} {from}>{to}"));
                        }
                        _ => {}
                    }
                }
            }
            if settings.leaders && settings.transfers > 0 && r.voters.contains(to) {
                if let Some(l) = loads.get(&leader) {
                    if l.1 >= load.1 + 2 {
                        out.push(format!("lead {id} {leader}>{to}"));
                    }
                }
            }
        }
    }
    out
}

/// Everything goes well and at once. Says how many moves and transfers there were, or that a state came back.
fn ideal(view: &mut View, settings: &Settings) -> Result<(usize, usize, usize), String> {
    let replicas: usize = view.ranges.values().map(|r| r.voters.len()).sum();
    let most = 4 * replicas + 4 * view.ranges.len() + 200;
    let small = view.ranges.len() <= 80;
    let mut seen = HashSet::new();
    let (mut moves, mut transfers) = (0, 0);
    for steps in 0..most {
        if small && !seen.insert(format!("{:?}", view.ranges)) {
            return Err(format!("a state came back after {steps} steps, {moves} moves"));
        }
        let actions = checked(view, settings);
        if actions.is_empty() {
            return Ok((moves, transfers, steps));
        }
        for action in actions {
            match action {
                Action::Move { range, from, to } => {
                    moves += 1;
                    let r = view.ranges.get_mut(&range).unwrap();
                    r.voters.remove(&from);
                    r.voters.insert(to);
                }
                Action::Transfer { range, to, .. } => {
                    transfers += 1;
                    view.ranges.get_mut(&range).unwrap().leader = Some(to);
                }
            }
        }
    }
    Err(format!("not at rest after {most} steps, {moves} moves, {transfers} transfers"))
}

#[derive(Clone, Copy, Debug)]
struct Kind {
    placement: u64,
    /// 0: three voters each; 1: one to five.
    voters: u64,
    /// Some ranges are frozen, have no leader or a leftover.
    holdups: bool,
    /// Some nodes are to go or lost their store.
    leaving: bool,
}

/// A cluster drawn at random.
fn cluster(d: &mut Draw, kind: Kind, most_nodes: u64, most_ranges: u64) -> View {
    let nodes = 3 + d.below(most_nodes - 2);
    let user = 1 + d.below(most_ranges);
    let fresh = if d.chance(50) { d.below(3).min(nodes - 3) } else { 0 };
    let mut view = View::default();
    for id in 1..=nodes {
        let mut n = NodeView::default();
        if kind.leaving {
            n.draining = id > 3 && d.chance(15);
            n.reseeded = d.chance(12);
        }
        view.nodes.insert(s(id), n);
    }
    let old = nodes - fresh;
    let sets: Vec<BTreeSet<ServerId>> = (0..2 + d.below(6))
        .map(|_| {
            let mut set = BTreeSet::new();
            while (set.len() as u64) < 3 {
                set.insert(s(1 + d.below(old)));
            }
            set
        })
        .collect();
    let lowest = d.chance(50);
    for id in 0..user + 2 {
        let want = if id < 2 || kind.voters == 0 { 3 } else { (1 + d.below(5)).min(old) };
        let voters: BTreeSet<ServerId> = if id < 2 {
            (1..=3).map(s).collect()
        } else if kind.placement == 2 && kind.voters == 0 {
            sets[d.below(sets.len() as u64) as usize].clone()
        } else {
            let mut set = BTreeSet::new();
            if kind.placement == 3 {
                // Neighbours on a line: far nodes share nothing.
                let first = 1 + d.below(old.saturating_sub(want).max(1) + u64::from(old > want));
                set.extend((first..first + want).filter(|n| *n <= old).map(s));
            }
            while (set.len() as u64) < want {
                let mut n = 1 + d.below(old);
                if kind.placement == 1 {
                    n = n.min(1 + d.below(old)).min(1 + d.below(old));
                }
                set.insert(s(n));
            }
            set
        };
        let can: Vec<ServerId> = voters
            .iter()
            .copied()
            .filter(|v| !view.nodes[v].reseeded)
            .collect();
        let mut leader = if can.is_empty() {
            None
        } else if lowest {
            Some(can[0])
        } else {
            Some(can[d.below(can.len() as u64) as usize])
        };
        let (mut live, mut leftovers) = (true, BTreeSet::new());
        if kind.holdups && id > 1 {
            live = !d.chance(10);
            if d.chance(8) {
                leader = None;
            }
            if d.chance(15) {
                let n = s(1 + d.below(nodes));
                if !voters.contains(&n) {
                    leftovers.insert(n);
                }
            }
        }
        view.ranges.insert(
            RangeId(id),
            RangeView { voters, leftovers, leader, live, pending: None },
        );
    }
    view
}

#[derive(Default)]
struct Tally {
    runs: usize,
    round: Vec<String>,
    missed: Vec<String>,
    replicas: BTreeMap<usize, usize>,
    leaders: BTreeMap<usize, usize>,
    /// Runs whose mean is ten or more, and those of them outside the band.
    asked: [usize; 2],
    outside: [Vec<String>; 2],
}

fn tally(seeds: u64, base: u64, kind: Kind, nodes: u64, ranges: u64, settings: impl Fn(&mut Draw) -> Settings) {
    let mut t = Tally::default();
    for seed in 0..seeds {
        let mut d = Draw(base * 1_000_003 + seed);
        let mut view = cluster(&mut d, kind, nodes, ranges);
        let settings = settings(&mut d);
        t.runs += 1;
        if let Err(what) = ideal(&mut view, &settings) {
            t.round.push(format!("seed {seed}: {what} {settings:?}"));
            continue;
        }
        let left = missed(&view, &settings);
        if let Some(first) = left.first() {
            t.missed.push(format!("seed {seed}: {} e.g. {first}, {} ranges {} nodes", left.len(), view.ranges.len(), view.nodes.len()));
        }
        let shape = shape(&view);
        *t.replicas.entry(shape[0].1 - shape[0].0).or_default() += 1;
        *t.leaders.entry(shape[1].1 - shape[1].0).or_default() += 1;
        let n = usable(&view).len();
        for which in 0..2 {
            let total: usize = usable(&view).values().map(|l| if which == 0 { l.0 } else { l.1 }).sum();
            if n > 1 && total >= 10 * n {
                t.asked[which] += 1;
                if !shape[which].2 {
                    t.outside[which].push(format!("seed {seed}: {:?} mean {:.1} on {n}", shape[which], total as f64 / n as f64));
                }
            }
        }
    }
    println!("RR1 {kind:?} nodes<={nodes} ranges<={ranges}: runs {} round {} missed {} | spread replicas {:?} leaders {:?} | mean>=10 asked {:?} outside {} and {}",
        t.runs, t.round.len(), t.missed.len(), t.replicas, t.leaders, t.asked, t.outside[0].len(), t.outside[1].len());
    for what in [&t.round, &t.missed, &t.outside[0], &t.outside[1]] {
        for line in what.iter().take(3) {
            println!("RR1    {line}");
        }
    }
}

fn kinds() -> impl Iterator<Item = Kind> {
    (0..4).flat_map(|placement| {
        [(0, false, false), (0, false, true), (0, true, true), (1, false, false), (1, true, true)]
            .into_iter()
            .map(move |(voters, holdups, leaving)| Kind { placement, voters, holdups, leaving })
    })
}

#[test]
fn rr1_random_small() {
    for (n, kind) in kinds().enumerate() {
        tally(4000, 1 + n as u64, kind, 9, 40, |_| Settings::default());
        tally(2000, 101 + n as u64, kind, 7, 12, |d| Settings {
            moves: 1 + d.below(6) as usize,
            transfers: 1 + d.below(3) as usize,
            leaders: d.chance(80),
        });
    }
}

#[test]
fn rr1_random_large() {
    for (n, kind) in kinds().enumerate() {
        tally(400, 201 + n as u64, kind, 14, 300, |_| Settings::default());
    }
    for (n, kind) in kinds().enumerate().filter(|(_, k)| k.voters == 0) {
        tally(40, 301 + n as u64, kind, 14, 1500, |_| Settings::default());
    }
}

/// A cluster in time: moves last, fail and are given up; a node can be down for long; the policy can see old news.
struct World {
    view: View,
    settings: Settings,
    d: Draw,
    longest: u64,
    failing: u64,
    /// A learner that a move left stays for ever (#316).
    learners_stay: bool,
    down: BTreeSet<ServerId>,
    /// How many ticks old the voters and the leaders are that the policy sees. What is under way it knows.
    lag: usize,
    old: VecDeque<BTreeMap<RangeId, RangeView>>,
    ends: BTreeMap<RangeId, u64>,
    gone: BTreeMap<(RangeId, ServerId), u64>,
    tick: u64,
    /// moves begun, moves done, transfers asked, transfers done, orders refused
    n: [usize; 5],
    /// The most replicas over the mean that a usable node had.
    over: f64,
}

impl World {
    fn new(view: View, seed: u64, longest: u64, failing: u64, lag: usize) -> Self {
        World {
            view, settings: Settings::default(), d: Draw(seed), longest, failing, learners_stay: false,
            down: BTreeSet::new(), lag, old: VecDeque::new(), ends: BTreeMap::new(), gone: BTreeMap::new(),
            tick: 0, n: [0; 5], over: 0.0,
        }
    }

    fn seen(&mut self) -> View {
        self.old.push_back(self.view.ranges.clone());
        while self.old.len() > self.lag + 1 {
            self.old.pop_front();
        }
        let mut view = self.view.clone();
        if self.lag > 0 {
            for (id, r) in &mut view.ranges {
                let old = &self.old[0][id];
                let pending = r.pending;
                *r = RangeView { pending, ..old.clone() };
            }
        }
        view
    }

    fn fall(&mut self, gone: ServerId) {
        self.down.insert(gone);
        for (id, r) in &mut self.view.ranges {
            if r.leader == Some(gone) {
                let can: Vec<_> = r.voters.iter().copied().filter(|v| *v != gone && !self.down.contains(v)).collect();
                r.leader = if can.is_empty() { None } else { Some(can[self.d.below(can.len() as u64) as usize]) };
                if matches!(r.pending, Some(Pending::Transfer { .. })) {
                    r.pending = None;
                    self.ends.remove(id);
                }
            }
        }
    }

    /// `false` once nothing is under way and the policy has nothing to begin.
    fn go(&mut self) -> bool {
        self.tick += 1;
        let now = self.tick;
        let due: Vec<RangeId> = self.ends.iter().filter(|(_, at)| **at <= now).map(|(id, _)| *id).collect();
        for id in due {
            self.ends.remove(&id);
            let r = self.view.ranges.get_mut(&id).unwrap();
            let (to, from) = match r.pending.take() {
                Some(Pending::Move { from, to }) => (to, Some(from)),
                Some(Pending::Transfer { to }) => (to, None),
                _ => continue,
            };
            let dead = self.down.contains(&to);
            let well = !dead && !self.d.chance(self.failing);
            match (from, well) {
                (Some(from), true) => {
                    self.n[1] += 1;
                    r.voters.remove(&from);
                    r.voters.insert(to);
                    if !self.down.contains(&from) {
                        r.leftovers.insert(from);
                        self.gone.insert((id, from), now + 1 + self.d.below(self.longest));
                    }
                    if r.leader == Some(from) {
                        r.leader = r.voters.iter().copied().find(|v| !self.down.contains(v));
                    }
                }
                (Some(_), false) if !dead && self.d.chance(50) => {
                    r.leftovers.insert(to);
                    if !self.learners_stay {
                        self.gone.insert((id, to), now + 1 + self.d.below(self.longest));
                    }
                }
                (None, true) if r.voters.contains(&to) => {
                    self.n[3] += 1;
                    r.leader = Some(to);
                }
                _ => {}
            }
        }
        let gone: Vec<_> = self.gone.iter().filter(|(_, at)| **at <= now).map(|(k, _)| *k).collect();
        for (id, node) in gone {
            self.gone.remove(&(id, node));
            self.view.ranges.get_mut(&id).unwrap().leftovers.remove(&node);
        }
        let seen = self.seen();
        let actions = checked(&seen, &self.settings);
        for action in &actions {
            match *action {
                Action::Move { range, from, to } => {
                    let r = self.view.ranges.get_mut(&range).unwrap();
                    if r.pending.is_some() || !r.voters.contains(&from) || r.voters.contains(&to) || r.leftovers.contains(&to) {
                        self.n[4] += 1;
                        continue;
                    }
                    self.n[0] += 1;
                    r.pending = Some(Pending::Move { from, to });
                    // One that goes to a dead node is given up after the longest time.
                    let takes = if self.down.contains(&to) { self.longest } else { 1 + self.d.below(self.longest) };
                    self.ends.insert(range, now + takes);
                }
                Action::Transfer { range, from, to } => {
                    let r = self.view.ranges.get_mut(&range).unwrap();
                    if r.pending.is_some() || r.leader != Some(from) || !r.voters.contains(&to) {
                        self.n[4] += 1;
                        continue;
                    }
                    self.n[2] += 1;
                    r.pending = Some(Pending::Transfer { to });
                    self.ends.insert(range, now + 1);
                }
            }
        }
        let loads = usable(&self.view);
        let mean = loads.values().map(|l| l.0).sum::<usize>() as f64 / loads.len().max(1) as f64;
        let most = loads.values().map(|l| l.0).max().unwrap_or(0) as f64;
        self.over = self.over.max(most - mean);
        let calm = self.old.iter().all(|old| *old == self.view.ranges);
        !(actions.is_empty() && self.ends.is_empty() && self.gone.is_empty() && calm)
    }

    /// Goes on to the rest, for at most `most` ticks. `None` if it did not come.
    fn rest(&mut self, most: u64) -> Option<u64> {
        let from = self.tick;
        while self.go() {
            if self.tick >= from + most {
                return None;
            }
        }
        Some(self.tick - from)
    }
}

fn splits(nodes: u64, user: u64) -> View {
    super::model::as_splits_leave_it(nodes, user)
}

/// X2's proposed start: ten ranges spread so that each node has three replicas and leads one, each split into `per`.
fn copysets(per: u64, step: [u64; 2], interleaved: bool) -> View {
    let mut view = splits(10, 10 * per);
    for n in 0..10 * per {
        let set = if interleaved { n % 10 } else { n / per };
        let on = |by: u64| s(1 + (set + by) % 10);
        let r = view.ranges.get_mut(&RangeId(n + 2)).unwrap();
        r.voters = BTreeSet::from([on(0), on(step[0]), on(step[1])]);
        r.leader = Some(on(0));
    }
    view
}

#[test]
fn rr1_copysets() {
    let settings = Settings::default();
    for per in [10, 30, 100, 150] {
        for step in [[1, 2], [1, 3], [2, 5], [1, 5]] {
            for interleaved in [false, true] {
                let mut view = copysets(per, step, interleaved);
                let a = ideal(&mut view, &settings);
                let before = shape(&view);
                view.nodes.insert(s(11), NodeView::default());
                let b = ideal(&mut view, &settings);
                let added = shape(&view);
                let leads: Vec<usize> = usable(&view).values().map(|l| l.1).collect();
                view.nodes.get_mut(&s(5)).unwrap().draining = true;
                let c = ideal(&mut view, &settings);
                println!("RR1 copysets per {per} step {step:?} interleaved {interleaved}: start {a:?} {before:?} add {b:?} {added:?} leads {leads:?} remove {c:?} {:?} missed {}", shape(&view), missed(&view, &settings).len());
            }
        }
    }
}

#[test]
fn rr1_two_join_and_old_news() {
    for lag in [0, 1, 3, 10, 30] {
        for (longest, failing) in [(1, 0), (5, 0), (20, 10)] {
            for (nodes, user) in [(5, 58), (5, 118), (10, 1000)] {
                let mut lines = Vec::new();
                for seed in 0..if user == 1000 { 2 } else { 20 } {
                    let mut view = splits(nodes, user);
                    ideal(&mut view, &Settings::default()).unwrap();
                    let mut w = World::new(view, seed, longest, failing, lag);
                    w.rest(10);
                    w.view.nodes.insert(s(nodes + 1), NodeView::default());
                    w.view.nodes.insert(s(nodes + 2), NodeView::default());
                    w.over = 0.0;
                    let rest = w.rest(20_000);
                    lines.push((rest, w.n, w.over, shape(&w.view)));
                }
                let never = lines.iter().filter(|l| l.0.is_none()).count();
                let most = lines.iter().filter_map(|l| l.0).max();
                let moves = lines.iter().map(|l| l.1[1]).max();
                let transfers = lines.iter().map(|l| l.1[3]).max();
                let over = lines.iter().map(|l| l.2).fold(0.0, f64::max);
                let outside = lines.iter().filter(|l| !l.3[0].2 || !l.3[1].2).count();
                println!("RR1 two join: lag {lag} pace {longest}/{failing} {nodes} nodes {user} ranges: never at rest {never} of {}, ticks {most:?}, moves done {moves:?}, transfers done {transfers:?}, most over the mean on the way {over:.1}, outside the band {outside}, first {:?}", lines.len(), lines[0]);
            }
        }
    }
}

#[test]
fn rr1_a_node_that_is_down() {
    for (nodes, user) in [(6, 118), (10, 1000)] {
        for (what, dead) in [("nobody", 0), ("node 4", 4), ("node 1", 1)] {
            for change in ["add", "drain 5", "leaders"] {
                let mut view = splits(nodes, user);
                ideal(&mut view, &Settings::default()).unwrap();
                let mut w = World::new(view, 7, 20, 0, 0);
                w.rest(10);
                if dead > 0 {
                    w.fall(s(dead));
                    w.rest(50);
                }
                match change {
                    "add" => {
                        w.view.nodes.insert(s(nodes + 1), NodeView::default());
                    }
                    "drain 5" => w.view.nodes.get_mut(&s(5)).unwrap().draining = true,
                    _ => {
                        // Node 6 leads all that it can.
                        for r in w.view.ranges.values_mut().skip(2) {
                            if r.voters.contains(&s(6)) {
                                r.leader = Some(s(6));
                            }
                        }
                    }
                }
                w.n = [0; 5];
                let rest = w.rest(3000);
                let all: Vec<(u64, usize, usize)> = super::model::loads(&w.view).iter().map(|(n, l)| (n.0, l.0, l.1)).collect();
                let counts = w.n;
                // It comes back, or an operator asks for its removal.
                w.down.clear();
                let back = w.rest(20_000);
                println!("RR1 down: {nodes} nodes {user} ranges, down {what}, then {change}: rest in 3000 ticks {rest:?}, [moves begun, done, transfers asked, done, refused] {counts:?}, (node, replicas, leads) {all:?}; back: rest {back:?} {:?}", shape(&w.view));
            }
        }
    }
}

#[test]
fn rr1_random_world() {
    // Clusters at random, with moves that last and fail, and events on the way.
    for (n, kind) in kinds().filter(|k| k.voters == 0).enumerate() {
        for stay in [false, true] {
            let (mut never, mut missed_, mut out) = (Vec::new(), Vec::new(), [0, 0]);
            let mut ticks = 0;
            for seed in 0..600 {
                let mut d = Draw(77_000_000 * (1 + n as u64) + seed);
                let view = cluster(&mut d, kind, 9, 120);
                let mut w = World::new(view, d.next(), 1 + d.below(20), d.below(30), d.below(3) as usize);
                w.learners_stay = stay;
                for _ in 0..d.below(6) {
                    for _ in 0..d.below(60) {
                        w.go();
                    }
                    let nodes = w.view.nodes.len() as u64;
                    match d.below(5) {
                        0 => {
                            w.view.nodes.insert(s(nodes + 1), NodeView::default());
                        }
                        1 if nodes > 4 => w.view.nodes.get_mut(&s(4 + d.below(nodes - 3))).unwrap().draining = true,
                        2 => {
                            w.down.clear();
                            w.fall(s(1 + d.below(nodes)));
                        }
                        3 => {
                            let id = RangeId(2 + d.below(w.view.ranges.len() as u64 - 2));
                            let r = w.view.ranges.get_mut(&id).unwrap();
                            r.live = !r.live;
                        }
                        _ => {
                            w.view.nodes.insert(s(nodes + 1), NodeView::default());
                            w.view.nodes.insert(s(nodes + 2), NodeView::default());
                        }
                    }
                }
                w.down.clear();
                match w.rest(20_000) {
                    None => never.push(seed),
                    Some(t) => ticks = ticks.max(t),
                }
                let left = missed(&w.view, &w.settings);
                if let Some(first) = left.first() {
                    missed_.push((seed, first.clone()));
                }
                let n = usable(&w.view).len();
                let shape = shape(&w.view);
                for which in 0..2 {
                    let total: usize = usable(&w.view).values().map(|l| if which == 0 { l.0 } else { l.1 }).sum();
                    out[which] += usize::from(n > 1 && total >= 10 * n && !shape[which].2);
                }
            }
            println!("RR1 world {kind:?} learners stay {stay}: never at rest {} {:?}, most ticks {ticks}, missed {} {:?}, outside the band {out:?}", never.len(), never.iter().take(3).collect::<Vec<_>>(), missed_.len(), missed_.iter().take(2).collect::<Vec<_>>());
        }
    }
}

/// Does the balance check see ranges that have no leader for good?
#[test]
fn rr1_ranges_without_a_leader() {
    use ananke_env::sim::TraceRecord;
    use ananke_env::{Instant, NodeId, RangeCause, TraceEvent};
    for lost in [0_u64, 1, 6, 60, 114] {
        let bound = std::time::Duration::from_nanos(10);
        let after = [crate::invariants::balance::After::Instant(Instant::from_nanos(100))];
        let mut check = crate::invariants::balance::Balance::new(1..=6, bound, after);
        let mut push = |at: u64, on: u64, event: TraceEvent| {
            let at = Instant::from_nanos(at);
            check.push(&TraceRecord { at, decided: at, node: Some(NodeId::new(on as u32)), event });
        };
        for range in 0..120 {
            for by in 0..3 {
                push(1, 1 + (range + by) % 6, TraceEvent::RangeCreated {
                    range, cause: RangeCause::Snapshot, parent: None, start: bytes::Bytes::new(),
                    end: bytes::Bytes::new(), generation: 1, voters: Vec::new(), floor_index: 0,
                    floor_term: 0, incarnation: 1,
                });
            }
            let server = 1 + range % 6;
            push(2, server, TraceEvent::RaftLeader { server, range, term: 1, last_index: 1 });
        }
        for range in 0..lost {
            let server = 1 + range % 6;
            push(50, server, TraceEvent::RaftTerm { server, range, term: 2, role: "follower", received: None });
        }
        push(200, 1, TraceEvent::TimeAdvanced { to: Instant::from_nanos(200) });
        println!("RR1 {lost} of 120 ranges have no leader: {:?}, windows {}", check.verdict(), check.windows().len());
    }
}
