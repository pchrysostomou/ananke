//! Repair 6 of #319: the second review's random histories, and three questions about the repair (below the line).
#![allow(missing_docs, clippy::all, unused)]
use ananke_env::sim::TraceRecord;
use ananke_env::{ApplyEffect, Instant, NodeId, RangeCause, RangeRemovedCause, RangeState, RecoveredAs, TraceEvent};
use ananke_raft::apply::user_key;
use ananke_shard::{invariants as new, invariants_mid as mid, invariants_old as old};
use bytes::Bytes;
use std::collections::BTreeMap;

pub struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
    fn of(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Val { s: u8, e: u8, g: u64, v: Vec<u64> }
impl Val {
    fn has(&self, k: u8) -> bool { self.s <= k && k < self.e }
}
#[derive(Clone, Debug)]
pub enum Entry { Write(u8), Split(u8, u64), Joint(Vec<u64>, Vec<u64>), Final(Vec<u64>), Noop }
pub struct Range { floor: u64, log: Vec<(Entry, u64)>, vals: BTreeMap<u64, Val>, inert: bool }
impl Range {
    fn at(&self, i: u64) -> (u64, Val) {
        self.vals.range(..=i).next_back().map(|(i, v)| (*i, v.clone())).expect("a value")
    }
    fn end(&self) -> u64 { self.floor + self.log.len() as u64 }
}
#[derive(Clone)]
pub struct Rep { at: u64, val: Val, change: u64, dup: bool }
pub fn rec(node: u64, event: TraceEvent) -> TraceRecord {
    TraceRecord { at: Instant::from_nanos(1), decided: Instant::from_nanos(1), node: Some(NodeId::new(node as u32)), event }
}
pub fn k(b: u8) -> Bytes { user_key(&[b]) }
pub fn desc(n: u64, r: u64, index: u64, applied: u64, v: &Val) -> TraceRecord {
    rec(n, TraceEvent::RangeDescriptor { range: r, index, applied, start: k(v.s), end: k(v.e), generation: v.g, voters: v.v.clone(), state: RangeState::Live })
}
pub fn made(n: u64, r: u64, cause: RangeCause, parent: Option<u64>, floor: u64, term: u64, v: &Val) -> TraceRecord {
    rec(n, TraceEvent::RangeCreated { range: r, cause, parent, start: k(v.s), end: k(v.e), generation: v.g, voters: v.v.clone(), floor_index: floor, floor_term: term, incarnation: 1 })
}
pub fn apply(n: u64, r: u64, i: u64, term: u64, key: Option<u8>, effect: ApplyEffect) -> TraceRecord {
    rec(n, TraceEvent::RaftApply { server: n, range: r, index: i, entry_term: term, hash: r * 1000 + i, key: key.map(|b| Bytes::copy_from_slice(&[b])), effect })
}
pub fn recovered(n: u64, r: u64, at: u64) -> TraceRecord {
    rec(n, TraceEvent::RaftRecovered { server: n, range: r, term: 2, applied: at, last_index: at, incarnation: 1, state: RecoveredAs::Neither })
}
/// The records of one entry, and what it leaves: the replica's value, and a right half.
pub fn step(n: u64, r: u64, i: u64, e: &(Entry, u64), own: &Val, flip: bool, bad: Option<u64>, out: &mut Vec<TraceRecord>) -> (Option<Val>, Option<(u64, Val)>) {
    let t = e.1;
    match &e.0 {
        Entry::Write(key) => {
            let effect = if own.has(*key) != flip { ApplyEffect::Applied } else { ApplyEffect::OutOfSpan };
            out.push(apply(n, r, i, t, Some(*key), effect));
            (None, None)
        }
        Entry::Noop => { out.push(apply(n, r, i, t, None, ApplyEffect::None)); (None, None) }
        Entry::Joint(..) => { out.push(apply(n, r, i, t, None, ApplyEffect::None)); (None, None) }
        Entry::Final(v) => {
            let mut val = own.clone();
            val.g += 1;
            val.v = v.clone();
            match bad { Some(0) => val.g -= 1, Some(1) => val.v = own.v.clone(), Some(_) => val.e -= 1, None => {} }
            out.push(desc(n, r, i, i, &val));
            out.push(apply(n, r, i, t, None, ApplyEffect::None));
            (Some(val), None)
        }
        Entry::Split(key, right) => {
            let mut l = Val { s: own.s, e: *key, g: own.g + 1, v: own.v.clone() };
            let mut x = Val { s: *key, e: own.e, g: own.g + 1, v: own.v.clone() };
            match bad { Some(0) => x.s += 1, Some(1) => l.e = own.e, Some(2) => { l.g += 1; x.g += 1 } Some(_) => x.g += 1, None => {} }
            out.push(rec(n, TraceEvent::RangeSplit { range: r, right: *right, key: k(*key), index: i }));
            out.push(desc(n, r, i, i, &l));
            out.push(made(n, *right, RangeCause::Split, Some(r), i, 1, &x));
            out.push(apply(n, r, i, t, None, ApplyEffect::Took));
            (Some(l), Some((*right, x)))
        }
    }
}
pub const KINDS: [&str; 12] = ["states a cut span", "states a wide span", "states wrong voters", "one apply flipped", "reads outside its span", "splits wrongly", "final wrong", "installs a wrong value", "id taken twice", "forgets a change", "applies a change without its descriptor", "two nodes state one wrong span"];

/// One history. The schedule is the same with and without the fault. Also gives the changes of the truth, for an all-knowing replica.
pub fn gen_run(seed: u64, fault: Option<usize>) -> (Vec<TraceRecord>, Vec<TraceRecord>) {
    let mut g = Rng(seed);
    let mut f = Rng(seed ^ 0xabcd_ef01);
    let (w, w2, begin, d) = (1 + f.of(3), 1 + f.of(3), 3 + f.of(35), [0, 1, 1, 2, 1000][f.of(5) as usize]);
    let mut spent = 0u32;
    let kind = |x: usize| fault == Some(x);
    let mut out = Vec::new();
    let mut all_knowing = Vec::new();
    let first = Val { s: b'a', e: b'z', g: 1, v: vec![1, 2, 3] };
    let mut ranges: BTreeMap<u64, Range> = BTreeMap::new();
    ranges.insert(2, Range { floor: 0, log: vec![], vals: [(0, first.clone())].into(), inert: false });
    let mut nodes: BTreeMap<u64, BTreeMap<u64, Rep>> = BTreeMap::new();
    let mut run: BTreeMap<u64, u64> = BTreeMap::new();
    let (mut term, mut id, mut lease, mut runs) = (1u64, 10u64, 0u64, 100u64);
    let mut block: BTreeMap<u64, (u64, u64)> = BTreeMap::new();
    all_knowing.push(made(9, 2, RangeCause::Bootstrap, None, 0, 0, &first));
    all_knowing.push(rec(9, TraceEvent::RangesRestated { ranges: vec![2], run: 900, departed: vec![] }));
    for n in 1..=4u64 {
        nodes.insert(n, BTreeMap::new());
        if n < 4 {
            out.push(made(n, 2, RangeCause::Bootstrap, None, 0, 0, &first));
            nodes.get_mut(&n).unwrap().insert(2, Rep { at: 0, val: first.clone(), change: 0, dup: false });
        }
        runs += 1;
        run.insert(n, runs);
        out.push(rec(n, TraceEvent::RangesRestated { ranges: if n < 4 { vec![2] } else { vec![] }, run: runs, departed: vec![] }));
    }
    let (steps, drain) = (30 + g.of(60), g.of(2) == 0);
    for now in 0..steps + if drain { 60 } else { 0 } {
        let draining = now >= steps;
        let what = if draining { 50 } else { g.of(100) };
        let live: Vec<u64> = ranges.iter().filter(|(_, r)| !r.inert).map(|(i, _)| *i).collect();
        let r = live[g.of(live.len() as u64) as usize];
        let n = 1 + g.of(4);
        let (a, b, c) = (g.next(), g.next(), g.next());
        let wrong = fault.is_some() && now >= begin && n == w;
        if what < 35 {
            let (top, val) = { let x = &ranges[&r]; (x.end(), x.at(x.end()).1) };
            let holders: Vec<u64> = nodes.iter().filter(|(_, m)| m.contains_key(&r)).map(|(n, _)| *n).collect();
            if holders.iter().filter(|n| val.v.contains(n)).count() * 2 <= val.v.len() { continue; }
            let l = holders[(a % holders.len() as u64) as usize];
            term += 1;
            out.push(rec(l, TraceEvent::RaftLeader { server: l, range: r, term, last_index: top }));
            let x = b % 100;
            if x < 55 {
                let key = if c % 4 == 0 { b'a' + (c / 7 % 25) as u8 } else { val.s + (c / 7 % u64::from(val.e - val.s)) as u8 };
                ranges.get_mut(&r).unwrap().log.push((Entry::Write(key), term));
            } else if x < 80 && val.e - val.s >= 3 && ranges.len() < 9 {
                let key = val.s + 1 + (c / 7 % u64::from(val.e - val.s - 1)) as u8;
                id += 1;
                let mut right = id;
                let twice = b / 100 % 3 == 0;
                if kind(8) && twice && now >= begin {
                    if let Some((had, _)) = block.iter().find(|(i, by)| **by == (l, run[&l]) && **i != r) { right = *had; }
                }
                if right == id {
                    lease += 1;
                    out.push(rec(l, TraceEvent::RangeIdsLeased { node: l, run: run[&l], first: id, last: id, index: lease }));
                    block.insert(id, (l, run[&l]));
                }
                all_knowing.push(rec(9, TraceEvent::RaftLeader { server: 9, range: r, term, last_index: top }));
                all_knowing.push(rec(9, TraceEvent::RangeIdsLeased { node: 9, run: 900, first: id, last: id, index: 1000 + id }));
                let x = Val { s: key, e: val.e, g: val.g + 1, v: val.v.clone() };
                let entry = (Entry::Split(key, right), term);
                step(9, r, top + 1, &(Entry::Split(key, right), term), &val, false, None, &mut all_knowing);
                let p = ranges.get_mut(&r).unwrap();
                p.log.push(entry);
                p.vals.insert(top + 1, Val { s: val.s, e: key, g: val.g + 1, v: val.v.clone() });
                // A right half that may take a used id does nothing more, in both twins, under its own number here.
                ranges.insert(id, Range { floor: top + 1, log: vec![], vals: [(top + 1, x)].into(), inert: twice });
            } else if x < 95 {
                let to = if val.v.len() == 3 { vec![1, 2, 3, 4] } else { vec![1, 2, 3] };
                for (i, old, new, joint) in [(top + 1, val.v.clone(), to.clone(), true), (top + 2, to.clone(), vec![], false)] {
                    for (n, o) in [(l, &mut out), (9, &mut all_knowing)] {
                        o.push(rec(n, TraceEvent::RaftAppend { server: n, range: r, index: i, entry_term: term, hash: r * 1000 + i }));
                        o.push(rec(n, TraceEvent::RaftConfig { server: n, range: r, index: i, old: old.clone(), new: new.clone(), joint, learners: vec![] }));
                    }
                }
                let entries = [(Entry::Joint(val.v.clone(), to.clone()), term), (Entry::Final(to.clone()), term)];
                step(9, r, top + 1, &entries[0], &val, false, None, &mut all_knowing);
                step(9, r, top + 2, &entries[1], &val, false, None, &mut all_knowing);
                let p = ranges.get_mut(&r).unwrap();
                p.log.extend(entries);
                p.vals.insert(top + 2, Val { g: val.g + 1, v: to, ..val });
            } else {
                ranges.get_mut(&r).unwrap().log.push((Entry::Noop, term));
            }
        } else if what < 80 {
            let Some(mut rep) = nodes[&n].get(&r).cloned() else { continue };
            let silent = !draining && a % 4 == 0;
            for _ in 0..1 + b % 3 {
                let x = &ranges[&r];
                if rep.at >= x.end() { break; }
                let entry = &x.log[(rep.at - x.floor) as usize];
                let i = rep.at + 1;
                let once = wrong && spent == 0;
                let bad = match &entry.0 {
                    Entry::Split(..) if kind(5) && once => { spent += 1; Some(f.of(4)) }
                    Entry::Final(..) if kind(6) && once => { spent += 1; Some(f.of(3)) }
                    _ => None,
                };
                let flip = kind(3) && once && matches!(entry.0, Entry::Write(_)) && { spent += 1; true };
                if let Entry::Split(key, _) = &entry.0 {
                    if !(rep.val.s < *key && *key < rep.val.e) { rep.val = x.at(rep.at).1; }
                }
                let mut said = Vec::new();
                let (own, right) = step(n, r, i, entry, &rep.val, flip, bad, &mut said);
                if kind(10) && once && own.is_some() {
                    spent += 1;
                    said.retain(|r| !matches!(r.event, TraceEvent::RangeDescriptor { .. }));
                }
                if !silent { out.extend(said); }
                rep.at = i;
                if let Some(own) = own { (rep.val, rep.change) = (own, i); }
                if let Some((_, val)) = right {
                    let new = *ranges.iter().find(|(id, y)| **id != 2 && y.floor == i && matches!(entry.0, Entry::Split(k, _) if k == y.vals[&i].s)).expect("made").0;
                    let dup = matches!(entry.0, Entry::Split(_, id) if id != new);
                    nodes.get_mut(&n).unwrap().entry(new).or_insert(Rep { at: i, val, change: i, dup });
                }
            }
            nodes.get_mut(&n).unwrap().insert(r, rep);
            if silent || (!draining && c % 40 == 0) {
                out.push(rec(n, TraceEvent::NodeCrashed { node: NodeId::new(n as u32) }));
                let states = fault.is_some() && now >= begin && spent == 0 && (n == w || kind(11) && n == w2) && nodes[&n].contains_key(&r);
                if states {
                    let x = &ranges[&r];
                    let rep = nodes.get_mut(&n).unwrap().get_mut(&r).unwrap();
                    let was = rep.val.clone();
                    match fault {
                        Some(0) | Some(11) => { rep.val.e = rep.val.s + (rep.val.e - rep.val.s + 1) / 2; rep.val.g += if kind(11) { 1000 } else { d } }
                        Some(1) => { (rep.val.s, rep.val.e) = (b'a', b'z'); rep.val.g += d }
                        Some(2) => { rep.val.v = vec![1, 2, 3, 4, 5]; rep.val.g += d }
                        Some(9) => if let Some((_, v)) = x.vals.range(..rep.change).next_back() { rep.val = v.clone() },
                        _ => {}
                    }
                    if rep.val != was && !(kind(11) && n != w2) { spent += 1; }
                }
                for (r, rep) in &nodes[&n] {
                    if rep.dup { continue; }
                    out.push(recovered(n, *r, rep.at));
                    out.push(desc(n, *r, rep.change, rep.at, &rep.val));
                }
                runs += 1;
                run.insert(n, runs);
                out.push(rec(n, TraceEvent::RangesRestated { ranges: nodes[&n].keys().copied().collect(), run: runs, departed: vec![] }));
            }
        } else if what < 90 {
            let Some(rep) = nodes[&n].get(&r) else { continue };
            let key = b'a' + (a % 25) as u8;
            let outside = kind(4) && wrong && spent == 0 && !rep.val.has(key);
            if rep.val.has(key) || outside {
                if outside { spent += 1; }
                out.push(rec(n, TraceEvent::RaftRead { server: n, range: r, index: rep.at, lease: false, key: Bytes::copy_from_slice(&[key]), applied: rep.at }));
            }
        } else if what < 97 {
            let Some(from) = nodes.iter().filter_map(|(_, m)| m.get(&r)).map(|x| x.at).max() else { continue };
            let (change, truth) = ranges[&r].at(from);
            let mine = &nodes[&n];
            if mine.get(&r).is_some_and(|x| x.at >= from) || !mine.contains_key(&r) && !truth.v.contains(&n) { continue; }
            let meets = mine.iter().any(|(o, x)| { let v = ranges[o].at(x.at).1; *o != r && v.s < truth.e && truth.s < v.e });
            if meets { continue; }
            let mut val = truth;
            if kind(7) && wrong && spent == 0 { spent += 1; val.e = val.s + (val.e - val.s + 1) / 2; val.g += d; }
            if mine.contains_key(&r) {
                out.push(recovered(n, r, from));
                out.push(desc(n, r, change, from, &val));
            } else {
                out.push(made(n, r, RangeCause::Snapshot, None, from, 1, &val));
            }
            nodes.get_mut(&n).unwrap().insert(r, Rep { at: from, val, change, dup: false });
        } else if nodes[&n].get(&r).is_some_and(|x| !ranges[&r].at(x.at).1.v.contains(&n)) {
            let x = nodes.get_mut(&n).unwrap().remove(&r).unwrap();
            out.push(rec(n, TraceEvent::RangeRemoved { range: r, generation: x.val.g, incarnation: 1, cause: RangeRemovedCause::Collected, kept: None }));
        }
    }
    (out, all_knowing)
}
macro_rules! named {
    ($m:ident, $records:expr, $ask:ident) => {{
        let c = $m::folded($records);
        let mut v: Vec<(&str, String)> = Vec::new();
        for (n, f) in [("7", $m::Fold::DescriptorAgreement), ("9", $m::Fold::ServingWithinSpan), ("10", $m::Fold::GenerationsRise), ("18i", $m::Fold::RangeIds), ("18", $m::Fold::SplitLineage), ("19", $m::Fold::Tiling)] {
            if let Err(e) = $ask!(c, f) { v.push((n, e)); }
        }
        v
    }};
}
macro_rules! at_once { ($c:ident, $f:ident) => { $c.verdict_of($f) }; }
macro_rules! at_end { ($c:ident, $f:ident) => { $c.verdict_of($f).and($c.ended_of($f)) }; }
pub type Named = Vec<(&'static str, String)>;
pub fn by_old(r: &[TraceRecord]) -> Named { named!(old, r, at_once) }
pub fn by_new(r: &[TraceRecord]) -> Named { named!(new, r, at_end) }
pub fn folds(n: &Named) -> String { n.iter().map(|x| x.0).collect::<Vec<_>>().join("+") }

pub fn seeds() -> (u64, u64) {
    let of = |name: &str, or: u64| std::env::var(name).ok().and_then(|v| v.parse().ok()).unwrap_or(or);
    (of("ANANKE_SEED_BASE", 0), of("ANANKE_SEEDS", 2000))
}
#[test]
pub fn main_and_new_on_the_same_histories() {
    let (base, count) = seeds();
    let (base, count) = (base * 5, count * 5);
    let lines = std::sync::Mutex::new(BTreeMap::<String, (u64, Vec<(u64, String)>)>::new());
    let next = std::sync::atomic::AtomicU64::new(0);
    std::thread::scope(|s| {
        for _ in 0..4 {
            s.spawn(|| loop {
                let at = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                if at >= count { break; }
                let seed = base + at;
                let say = |what: String, words: String| {
                    let mut l = lines.lock().unwrap();
                    let e = l.entry(what).or_default();
                    e.0 += 1;
                    e.1.push((seed, words));
                    e.1.sort();
                    e.1.truncate(3);
                };
                let (right, _) = gen_run(seed, None);
                let (t, tn) = (by_old(&right), by_new(&right));
                let waited = new::folded(&right).waited().iter().any(|w| w.1 > 0);
                let first = |n: &Named| n.first().map_or(String::new(), |x| x.1.chars().take(230).collect());
                say(format!("CORRECT old {:<9} new {:<9} waited {waited}", folds(&t), folds(&tn)), first(&tn));
                for kind in 0..KINDS.len() {
                    let (bad, knows) = gen_run(seed, Some(kind));
                    if bad == right { continue; }
                    let (a, b) = (by_old(&bad), by_new(&bad));
                    let mut full = knows;
                    full.extend(bad.iter().filter(|r| !matches!(r.event, TraceEvent::RangeIdsLeased { .. } | TraceEvent::RaftLeader { .. })).cloned());
                    let o = by_old(&full);
                    let class = match (a.is_empty(), b.is_empty()) {
                        (false, true) => format!("{}LOST by {:<8} twin {:<8} all-knowing {}", if a.iter().any(|x| x.1.contains("names right half")) { "[id named before] " } else { "" }, folds(&a), if t.is_empty() { "passes" } else { "named" }, folds(&o)),
                        (true, false) => format!("GAINED by {}", folds(&b)),
                        (true, true) => format!("neither, all-knowing {}", if o.is_empty() { "passes" } else { "names" }),
                        _ => "both".into(),
                    };
                    let any = new::folded(&bad).ended().is_err();
                    say(format!("KIND {:<40} {class}{}", KINDS[kind], if b.is_empty() && any { " (another check names it)" } else { "" }), first(&a));
                }
            });
        }
    });
    for (what, (n, seeds)) in lines.into_inner().unwrap() {
        println!("F319B {n:>7} {what}  e.g. {:?}", seeds.iter().map(|s| s.0).collect::<Vec<_>>());
        if what.contains("LOST") || what.starts_with("CORRECT") && !what.contains("new           ") {
            println!("F319B         {}: {}", seeds[0].0, seeds[0].1);
        }
    }
}
/// Prints one history, from its seed and kind.
#[test]
pub fn one_history() {
    let which = std::env::var("F319B_ONE").unwrap_or("1041:x,1289:x,1819:8,1481:8,4445:8".into());
    for one in which.split(',') {
        let (seed, kind) = one.split_once(':').unwrap();
        let (bad, _) = gen_run(seed.parse().unwrap(), kind.parse().ok());
        println!("ONE {one}: old {:?}\nONE new {:?}", by_old(&bad), by_new(&bad));
        for (i, r) in bad.iter().enumerate() { println!("ONE {i} n{} {:?}", r.node.unwrap().get(), r.event); }
    }
}
/// One crash between a split's durable apply and its trace, two writes of one key by the node's own statement, and the run ends.
#[test]
pub fn smallest() {
    let one = Val { s: b'a', e: b'z', g: 1, v: vec![1, 2, 3] };
    let (left, right) = (Val { e: b'm', g: 2, ..one.clone() }, Val { s: b'm', g: 2, ..one.clone() });
    let said = |n: u64, ranges: Vec<u64>, run: u64| rec(n, TraceEvent::RangesRestated { ranges, run, departed: vec![] });
    let mut r: Vec<_> = (1..=3).flat_map(|n| [made(n, 2, RangeCause::Bootstrap, None, 0, 0, &one), said(n, vec![2], n)]).collect();
    r.push(rec(3, TraceEvent::NodeCrashed { node: NodeId::new(3) }));
    r.extend([recovered(3, 2, 5), desc(3, 2, 5, 5, &left), recovered(3, 6, 5), desc(3, 6, 5, 5, &right), said(3, vec![2, 6], 9)]);
    for (what, writes) in [("one write", 1), ("two writes", 2)] {
        let mut r = r.clone();
        for i in 0..writes { r.push(apply(3, 2, 6 + i, 2, Some(b'b'), ApplyEffect::Applied)); }
        println!("SMALL {what}: main's whole verdict {:?}\nSMALL {what}: the new whole verdict {:?}", old::folded(&r).ended(), new::folded(&r).ended());
        r.push(desc(1, 2, 5, 5, &left));
        println!("SMALL {what}, then node 1 traces the split's value: the new check 10 {:?}", new::folded(&r).ended_of(new::Fold::GenerationsRise));
    }
}

// ---- Repair 6. "main" is 446526b2, "mid" is 19d74e55 (before the repair), "new" is the repaired form.
pub const CHECKS: [&str; 6] = ["7", "9", "10", "18i", "18", "19"];
pub fn by_mid(r: &[TraceRecord]) -> Named { named!(mid, r, at_end) }
pub fn of<'a>(n: &'a Named, c: &str) -> Option<&'a str> { n.iter().find(|x| x.0 == c).map(|x| x.1.as_str()) }
pub type Lines = std::sync::Mutex<BTreeMap<String, (u64, Vec<(u64, String)>)>>;
pub fn say(lines: &Lines, seed: u64, what: String, words: &str) {
    let mut l = lines.lock().unwrap();
    let e = l.entry(what).or_default();
    e.0 += 1;
    e.1.push((seed, words.chars().take(260).collect()));
    e.1.sort();
    e.1.truncate(3);
}
pub fn over(times: u64, each: impl Fn(u64, &Lines) + Sync) -> BTreeMap<String, (u64, Vec<(u64, String)>)> {
    let (base, count) = seeds();
    let (base, count) = (base * times, count * times);
    let lines = Lines::default();
    let next = std::sync::atomic::AtomicU64::new(0);
    std::thread::scope(|s| {
        for _ in 0..4 {
            s.spawn(|| loop {
                let at = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                if at >= count { break; }
                each(base + at, &lines);
            });
        }
    });
    lines.into_inner().unwrap()
}
pub fn show(tag: &str, lines: &BTreeMap<String, (u64, Vec<(u64, String)>)>) {
    for (what, (n, seeds)) in lines {
        println!("{tag} {n:>8} {what}  e.g. {:?}", seeds.iter().map(|s| s.0).collect::<Vec<_>>());
        if !seeds.is_empty() && (what.contains("!!") || what.contains("LET GO")) { println!("{tag}          {}: {}", seeds[0].0, seeds[0].1); }
    }
}
pub fn word(x: bool) -> &'static str { if x { "fails" } else { "passes" } }
/// Each check on its own, and the whole run, on the whole history.
#[test]
pub fn before_and_after_the_repair() {
    let lines = over(5, |seed, lines| {
        let (right, _) = gen_run(seed, None);
        let twin = by_old(&right);
        for kind in std::iter::once(None).chain((0..KINDS.len()).map(Some)) {
            let (records, _) = gen_run(seed, kind);
            if kind.is_some() && records == right { continue; }
            let name = if kind.is_some() { "faulty " } else { "correct" };
            say(lines, seed, format!("{name} histories"), "");
            let (o, m, n) = (by_old(&records), by_mid(&records), by_new(&records));
            for c in CHECKS {
                let (a, b, d) = (of(&o, c), of(&m, c), of(&n, c));
                if b.is_some() && d.is_none() {
                    say(lines, seed, format!("{name} check {c:<3} LET GO by the repair: main's own {}, main's other checks {}", word(a.is_some()), folds(&o)), b.unwrap());
                }
                if b.is_none() && d.is_some() { say(lines, seed, format!("{name} check {c:<3} !! WON by the repair: main's own {}", word(a.is_some())), d.unwrap()); }
                if a.is_none() && d.is_some() {
                    say(lines, seed, format!("{name} check {c:<3} {}main passes, new fails, mid {}", if kind.is_none() { "!! " } else { "" }, word(b.is_some())), d.unwrap());
                }
                if a.is_some() && d.is_none() { say(lines, seed, format!("{name} check {c:<3} main fails, new passes, mid {}, main on the twin {}", word(b.is_some()), word(of(&twin, c).is_some())), a.unwrap()); }
            }
            let whole = [old::folded(&records).ended().is_err(), mid::folded(&records).ended().is_err(), new::folded(&records).ended().is_err()];
            let bad = kind.is_none() && !whole[0] && whole[2] || kind.is_some() && whole[1] && !whole[2] && whole[0];
            say(lines, seed, format!("{name} whole run {}main {} mid {} new {}", if bad { "!! " } else { "" }, word(whole[0]), word(whole[1]), word(whole[2])), "");
        }
    });
    show("F319X", &lines);
}
/// A correct run may end anywhere: each prefix of a correct history is asked its end. Where main passes a prefix, no check may fail its end.
#[test]
pub fn a_correct_history_may_end_at_any_record() {
    let lines = over(20, |seed, lines| {
        let (records, _) = gen_run(seed, None);
        let (mut o, mut m, mut n) = (old::Checker::new(true), mid::Checker::new(true), new::Checker::new(true));
        let mut told = std::collections::BTreeSet::new();
        say(lines, seed, "histories".into(), "");
        let mut ends = 0u64;
        for r in &records {
            o.push(r); m.push(r); n.push(r);
            ends += 1;
            for (c, a, b, d) in [
                ("9", o.verdict_of(old::Fold::ServingWithinSpan), m.ended_of(mid::Fold::ServingWithinSpan), n.ended_of(new::Fold::ServingWithinSpan)),
                ("10", o.verdict_of(old::Fold::GenerationsRise), m.ended_of(mid::Fold::GenerationsRise), n.ended_of(new::Fold::GenerationsRise)),
                ("18", o.verdict_of(old::Fold::SplitLineage), m.ended_of(mid::Fold::SplitLineage), n.ended_of(new::Fold::SplitLineage)),
                ("19", o.verdict_of(old::Fold::Tiling), m.ended_of(mid::Fold::Tiling), n.ended_of(new::Fold::Tiling)),
            ] {
                if a.is_ok() && b.is_err() && told.insert((c, "mid")) { say(lines, seed, format!("check {c:<2} main passes a prefix, mid fails its end"), &b.unwrap_err()); }
                if a.is_ok() && let Err(d) = d && told.insert((c, "new")) { say(lines, seed, format!("!! check {c:<2} main passes a prefix, new fails its end"), &d); }
            }
            let whole = (o.ended().is_ok(), m.ended().is_ok(), n.ended());
            if whole.0 && !whole.1 && told.insert(("w", "mid")) { say(lines, seed, "whole: main passes a prefix, mid fails its end".into(), ""); }
            if whole.0 && let Err(d) = whole.2 && told.insert(("w", "new")) { say(lines, seed, "!! whole: main passes a prefix, new fails its end".into(), &d); }
        }
        let w = n.waited();
        for (f, k) in w { if k > 0 { say(lines, seed, format!("histories in which {f} waited"), ""); } }
        lines.lock().unwrap().entry("ends asked".into()).or_default().0 += ends;
    });
    show("F319P", &lines);
    assert!(lines.keys().all(|what| !what.starts_with("!!")), "a correct run fails");
}
/// The histories that 19d74e55 fails, the repaired form passes and main fails: what main names there, and in the correct twin.
#[test]
pub fn let_go_where_main_fails() {
    for seed in 0..5000 {
        let (right, _) = gen_run(seed, None);
        for kind in std::iter::once(None).chain((0..KINDS.len()).map(Some)) {
            let (r, _) = gen_run(seed, kind);
            if kind.is_some() && r == right { continue; }
            if old::folded(&r).ended().is_err() && mid::folded(&r).ended().is_err() && new::folded(&r).ended().is_ok() {
                let said = |n: Named| n.iter().map(|x| format!("{}: {}", x.0, x.1.chars().take(105).collect::<String>())).collect::<Vec<_>>().join(" | ");
                println!("F319W {seed} kind {kind:?} main {} || 19d74e55 {} || main on the twin {}", said(by_old(&r)), folds(&by_mid(&r)), folds(&by_old(&right)));
            }
        }
    }
}
