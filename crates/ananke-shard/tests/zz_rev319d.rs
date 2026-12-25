//! The fourth review of #319: check 10 beside a second form of its rule, the guard that check 18 lost, and traces by hand.
#![allow(missing_docs, clippy::all, unused)]
#[path = "zz_gen/c.rs"]
mod c;
#[path = "zz_gen/x.rs"]
mod x;
use ananke_env::sim::TraceRecord;
use ananke_env::{ApplyEffect, RangeCause, TraceEvent};
use ananke_shard::{invariants as new, invariants_mid as guarded, invariants_old as old};
use bytes::Bytes;
use c::{apply, back, begun, crashed, cut, desc, made, rec, recovered, restated, splits, val, w};
use std::collections::{BTreeMap, BTreeSet};

/// Check 10 as the entry tells it, asked again of the whole map at every record.
#[derive(Clone, Copy)]
struct Wrote { range: u64, index: u64, taken: u64, map: Option<u64> }
struct Waits { range: u64, index: u64, at: u64, by: u64, after: Option<(u64, u64)>, at_once: bool, landed: bool }
#[derive(Default)]
struct Told {
    own: BTreeMap<(u64, u64), (u64, u64)>,
    known: BTreeMap<(u64, u64), u64>,
    map: BTreeMap<u64, BTreeMap<u64, u64>>,
    seen: BTreeSet<(u64, u64)>,
    last: BTreeMap<Bytes, Wrote>,
    waits: Vec<Waits>,
    bad: bool,
    /// Waited, landed, wrong where it landed, wrong at a later value.
    count: [u64; 4],
}
fn breaks(g: u64, r: u64, last: Option<(u64, u64)>) -> bool {
    last.is_some_and(|(l, by)| if by == r { g < l } else { g <= l })
}
impl Told {
    fn at(&self, r: u64, i: u64) -> Option<u64> { self.map.get(&r)?.range(..=i).next_back().map(|(_, g)| *g) }
    fn before(&self, r: u64, i: u64) -> Option<u64> { self.map.get(&r)?.range(..i).next_back().map(|(_, g)| *g) }
    fn wrong(&self, w: &Waits) -> bool {
        match self.before(w.range, w.index) {
            None => true,
            Some(g) => breaks(g, w.range, w.after.and_then(|(r, i)| Some((self.before(r, i)?, r)))),
        }
    }
    fn put(&mut self, r: u64, i: u64, g: u64) { self.map.entry(r).or_default().entry(i).or_insert(g); }
    fn push(&mut self, record: &TraceRecord) {
        let n = record.node.map_or(0, |n| u64::from(n.get()));
        match &record.event {
            TraceEvent::RangeCreated { range, cause, generation, floor_index, .. } => {
                self.known.insert((n, *range), *floor_index);
                if matches!(cause, RangeCause::Bootstrap | RangeCause::Split) {
                    self.own.remove(&(n, *range));
                    self.put(*range, *floor_index, *generation);
                } else {
                    self.own.insert((n, *range), (*floor_index, *generation));
                }
            }
            TraceEvent::RangeDescriptor { range, index, applied, generation, .. } => {
                if self.known.get(&(n, *range)).is_some_and(|known| applied <= known) {
                    self.own.insert((n, *range), (*applied, *generation));
                } else {
                    self.put(*range, *index, *generation);
                }
            }
            TraceEvent::RaftRecovered { range, applied, .. } => { self.known.insert((n, *range), *applied); }
            TraceEvent::RangeRemoved { range, .. } => { self.own.remove(&(n, *range)); }
            TraceEvent::RaftRefused { .. } => self.own.retain(|(of, _), _| *of != n),
            TraceEvent::RaftApply { range, index, key, effect, .. } => {
                self.known.insert((n, *range), *index);
                if let (Some(key), ApplyEffect::Applied, false) = (key, *effect, self.bad) { self.write(n, *range, *index, key); }
            }
            _ => {}
        }
        if self.bad { return; }
        let mut waits = std::mem::take(&mut self.waits);
        for w in &mut waits {
            let lands = !w.landed && self.at(w.range, w.at).is_some_and(|g| g >= w.by);
            w.landed |= lands;
            self.count[1] += u64::from(lands);
            if w.landed && self.wrong(w) {
                self.count[if lands { 2 } else { 3 }] += u64::from(!self.bad);
                self.bad = true;
            }
        }
        self.waits = waits;
    }
    fn write(&mut self, n: u64, range: u64, index: u64, key: &Bytes) {
        if !self.seen.insert((range, index)) { return; }
        let map = self.before(range, index);
        let stated = self.own.get(&(n, range)).copied().filter(|(at, g)| *at < index && map.is_none_or(|m| m < *g));
        let last = self.last.get(key).copied();
        let late = last.filter(|l| l.range == range && l.index > index);
        let after = if late.is_some() { None } else { last };
        let Some(taken) = stated.map(|s| s.1).or(map) else { self.bad = true; return };
        let against = after.map(|l| (l.taken, l.range));
        if breaks(taken, range, against) { self.bad = true; return; }
        if let Some((at, by)) = stated && map.is_none_or(|m| breaks(m, range, against)) {
            let at_once = map.is_none_or(|m| breaks(m, range, after.and_then(|l| Some((l.map?, l.range)))));
            self.waits.push(Waits { range, index, at, by, after: after.map(|l| (l.range, l.index)), at_once, landed: false });
            self.count[0] += 1;
        }
        let now = match late {
            Some(l) => Wrote { taken: l.taken.max(taken), map: l.map.max(map), ..l },
            None => Wrote { range, index, taken, map },
        };
        self.last.insert(key.clone(), now);
    }
    fn ended(&self) -> bool { self.bad || self.waits.iter().any(|w| !w.landed && w.at_once || self.wrong(w)) }
}

#[derive(Default)]
struct Sum { n: u64, records: u64, count: [u64; 4], bad: u64, end_bad: u64, apart: u64, guard: [u64; 6], ends: [u64; 3], lines: Vec<String> }
/// One history by check 10 and by its second form at every record, and check 18 with the guard and without it.
fn both(name: &str, right: bool, t: &[TraceRecord], s: &mut Sum) {
    let (mut a, mut b, mut g, mut o) = (new::Checker::new(true), Told::default(), guarded::Checker::new(true), old::Checker::new(true));
    s.n += 1;
    s.records += t.len() as u64;
    let (mut apart, mut won, mut lost, mut worse) = (false, false, false, false);
    for (i, r) in t.iter().enumerate() {
        a.push(r);
        b.push(r);
        g.push(r);
        o.push(r);
        let mine = (b.bad, b.ended());
        let theirs = (a.verdict_of(new::Fold::GenerationsRise).is_err(), a.ended_of(new::Fold::GenerationsRise).is_err());
        if mine != theirs && !apart {
            apart = true;
            s.apart += 1;
            if s.apart < 4 { s.lines.push(format!("APART {name} at record {i}: second form {mine:?}, check 10 {theirs:?} {:.200}", format!("{:?}", a.ended_of(new::Fold::GenerationsRise)))); }
        }
        let (x, y) = (g.ended_of(guarded::Fold::SplitLineage).is_err(), a.ended_of(new::Fold::SplitLineage).is_err());
        won |= !x && y;
        lost |= x && !y;
        if right && !worse && y && o.verdict().is_ok() {
            worse = true;
            s.guard[4] += 1;
            if s.guard[4] < 4 { s.lines.push(format!("CHECK 18 FAILS A RIGHT PREFIX THAT MAIN PASSES {name} at {i}")); }
        }
    }
    s.guard[0] += u64::from(won);
    s.guard[1] += u64::from(lost);
    let (x, y) = (g.ended().is_err(), a.ended().is_err());
    s.guard[2] += u64::from(!x && y);
    s.guard[3] += u64::from(x && !y);
    if !x && y && s.guard[2] < 4 { s.lines.push(format!("WON BY THE GUARD'S END {name}: {:.260}; main {:.160}", format!("{:?}", a.ended()), format!("{:?}", o.ended()))); }
    let whole = [o.ended().is_err(), x, y];
    for (at, w) in whole.iter().enumerate() { s.ends[at] += u64::from(*w); }
    s.guard[5] += u64::from(right && !whole[0] && whole[2]);
    s.bad += u64::from(b.bad);
    s.end_bad += u64::from(b.ended());
    for (at, k) in b.count.iter().enumerate() { s.count[at] += k; }
}
fn print(name: &str, s: &Sum) {
    println!("D {name}: {} histories, {} records; writes waited {}, landed {}, wrong as they landed {}, wrong at a later value {}; check 10 fails {} at once, {} by the end; the two forms apart in {}", s.n, s.records, s.count[0], s.count[1], s.count[2], s.count[3], s.bad, s.end_bad, s.apart);
    println!("D {name}: without the guard check 18 also fails at some record {}, no longer {}; whole run also fails {}, no longer {}; whole runs failed by main {}, guard {}, new {}; right prefix main passes and 18 fails {}; right run main passes and new fails {}", s.guard[0], s.guard[1], s.guard[2], s.guard[3], s.ends[0], s.ends[1], s.ends[2], s.guard[4], s.guard[5]);
    for l in &s.lines { println!("D   {l}"); }
}
fn over(name: &str, right: bool, from: u64, times: u64, f: impl Fn(u64) -> Vec<TraceRecord> + Sync) -> u64 {
    let of = std::env::var("ANANKE_SEEDS").ok().and_then(|n| n.parse().ok()).unwrap_or(100u64) * times;
    let next = std::sync::atomic::AtomicU64::new(0);
    let sums = std::sync::Mutex::new(Vec::new());
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                let mut s = Sum::default();
                loop {
                    let at = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    if at >= of { break; }
                    both(&format!("{name} seed {}", from + at), right, &f(from + at), &mut s);
                }
                sums.lock().unwrap().push(s);
            });
        }
    });
    let mut all = Sum::default();
    for s in sums.into_inner().unwrap() {
        all.n += s.n; all.records += s.records; all.bad += s.bad; all.end_bad += s.end_bad; all.apart += s.apart;
        for i in 0..4 { all.count[i] += s.count[i]; }
        for i in 0..6 { all.guard[i] += s.guard[i]; }
        for i in 0..3 { all.ends[i] += s.ends[i]; }
        all.lines.extend(s.lines);
    }
    all.lines.truncate(6);
    print(name, &all);
    all.apart
}
#[test]
fn z_two_forms() {
    let mut apart = over("c correct", true, 8_800_000, 30, |seed| c::mine(seed, None, true).0);
    for kind in 0..c::KINDS.len() { apart += over(&format!("c kind {}", c::KINDS[kind]), false, 8_900_000 + 20_000 * kind as u64, 8, move |seed| c::mine(seed, Some(kind), true).0); }
    apart += over("x correct", true, 41_000_000, 10, |seed| x::gen_run(seed, None).0);
    for kind in 0..x::KINDS.len() { apart += over(&format!("x kind {}", x::KINDS[kind]), false, 41_100_000 + 20_000 * kind as u64, 3, move |seed| x::gen_run(seed, Some(kind)).0); }
    assert_eq!(apart, 0);
}

fn told(name: &str, t: &[TraceRecord]) {
    let say = |fails: Vec<String>| if fails.is_empty() { "passes".to_string() } else { fails.join(" | ") };
    let a = say(old::folded(t).ends_or(t));
    let b = say(guarded::folded(t).ends().into_iter().filter_map(|(f, e)| Some(format!("{f:?}: {:.170}", e.err()?))).collect());
    let c = say(new::folded(t).ends().into_iter().filter_map(|(f, e)| Some(format!("{f:?}: {:.170}", e.err()?))).collect());
    let first = |v: &dyn Fn(&[TraceRecord]) -> bool| (1..=t.len()).find(|n| v(&t[..*n]));
    let (m, n) = (first(&|t| old::folded(t).verdict().is_err()), first(&|t| new::folded(t).verdict().is_err()));
    println!("HAND {name}\n  main  [stops at {m:?} of {}] {a}\n  guard {b}\n  new   [stops at {n:?}] {c}", t.len());
}
trait Ends { fn ends_or(&self, t: &[TraceRecord]) -> Vec<String>; }
impl Ends for old::Checker {
    fn ends_or(&self, _: &[TraceRecord]) -> Vec<String> { self.verdicts().into_iter().filter_map(|(f, e)| Some(format!("{f:?}: {:.150}", e.err()?))).collect() }
}
fn lease(n: u64, run: u64, first: u64, last: u64, index: u64) -> TraceRecord { rec(n, TraceEvent::RangeIdsLeased { node: n, run, first, last, index }) }
fn leads(n: u64, r: u64, term: u64, at: u64) -> TraceRecord { rec(n, TraceEvent::RaftLeader { server: n, range: r, term, last_index: at }) }

/// A right run in which the guard matters: node 3 traces range 2's split first and makes no right half, the change below it is
/// untraced, node 9 has the right half at a generation that nobody traces before the run ends.
#[test]
fn z_guard_by_hand() {
    let (l5, x5) = (val(b'a', b't', 2), val(b't', b'z', 2));
    let (l8, x8) = (val(b'a', b'm', 3), val(b'm', b't', 3));
    let x10 = val(b'm', b'p', 4);
    for here in [false, true] {
        let mut t = begun();
        t.extend(back(5, &l5, Some(&x5)));
        t.extend([lease(3, 4, 21, 22, 2), leads(3, 2, 3, 5)]);
        if here { t.push(made(3, 21, RangeCause::Snapshot, None, 8, 1, &x8)); }
        t.extend([w(3, 2, 6, b'b'), w(3, 2, 7, b'b')]);
        let mut first = splits(3, 2, 8, 3, b'm', 21, &l8, &x8);
        first.remove(2);
        t.extend(first);
        t.extend([restated(9, vec![], 9), made(9, 21, RangeCause::Snapshot, None, 11, 1, &x10)]);
        t.extend(splits(2, 2, 5, 2, b't', 11, &l5, &x5));
        t.extend([w(2, 2, 6, b'b'), w(2, 2, 7, b'b')]);
        t.extend(splits(2, 2, 8, 3, b'm', 21, &l8, &x8));
        told(&format!("G1 the split's first tracer makes no right half (it has it: {here}); an install of generation 4 that no apply traces"), &t);
        t.extend([leads(2, 21, 2, 8)]);
        t.extend(splits(2, 21, 10, 2, b'p', 22, &x10, &val(b'p', b't', 4)));
        told("G1 and then the change is traced", &t);
    }
}

/// The sixth point of "What it does not do".
#[test]
fn z_sixth_point() {
    let (l, x) = (val(b'a', b'm', 2), val(b'm', b'z', 2));
    let start = || {
        let mut t = begun();
        t.extend(back(5, &l, Some(&x)));
        t.extend([lease(3, 4, 21, 24, 2), leads(3, 11, 2, 5)]);
        t
    };
    let first = splits(3, 11, 8, 2, b't', 21, &val(b'm', b't', 3), &val(b't', b'z', 3));
    let second = splits(3, 11, 10, 2, b'p', 22, &val(b'm', b'p', 4), &val(b'p', b't', 4));
    let parent = splits(1, 2, 5, 2, b'm', 11, &l, &x);
    let on_9 = |floor, v: &c::Val| vec![restated(9, vec![], 9), made(9, 11, RangeCause::Snapshot, None, floor, 1, v)];
    let join = |parts: &[Vec<TraceRecord>]| -> Vec<TraceRecord> { parts.concat() };
    told("S1 the right half splits once, and then its own split is traced", &join(&[start(), first.clone(), parent.clone()]));
    told("S2 the right half splits twice, its own split untraced", &join(&[start(), first.clone(), second.clone(), parent.clone()]));
    told("S3 its own split is traced between the two", &join(&[start(), first.clone(), parent.clone(), second.clone()]));
    told("S4 it splits once, node 9 installs it, and then its own split is traced", &join(&[start(), first.clone(), on_9(8, &val(b'm', b't', 3)), parent.clone()]));
    told("S5 node 9 installs it at the split, no split of its own, and then its own split is traced", &join(&[start(), on_9(5, &x), parent.clone()]));
    let mut without = parent.clone();
    without.remove(2);
    told("S6 node 9 installs it, and the first node that traces its split makes no right half; then node 2 traces it whole", &join(&[start(), on_9(5, &x), without, splits(2, 2, 5, 2, b'm', 11, &l, &x)]));
}
/// The same guard, and the right half is traced before the change below its split is.
#[test]
fn y_guard_again() {
    let (l5, x5) = (val(b'a', b't', 2), val(b't', b'z', 2));
    let (l8, x8, x10) = (val(b'a', b'm', 3), val(b'm', b't', 3), val(b'm', b'p', 4));
    let mut t = begun();
    t.extend(back(5, &l5, Some(&x5)));
    t.extend([crashed(1), recovered(1, 2, 5), recovered(1, 11, 5), desc(1, 2, 5, 5, &l5), desc(1, 11, 5, 5, &x5), restated(1, vec![2, 11], 5)]);
    t.extend([lease(3, 4, 21, 22, 2), leads(3, 2, 3, 5), w(3, 2, 6, b'b'), w(3, 2, 7, b'b')]);
    let mut first = splits(3, 2, 8, 3, b'm', 21, &l8, &x8);
    first.remove(2);
    t.extend(first);
    t.extend([restated(9, vec![], 9), made(9, 21, RangeCause::Snapshot, None, 11, 1, &x10), w(1, 2, 6, b'b'), w(1, 2, 7, b'b')]);
    t.extend(splits(1, 2, 8, 3, b'm', 21, &l8, &x8));
    t.extend(splits(2, 2, 5, 2, b't', 11, &l5, &x5));
    told("G2 cut before the change of generation 4 is traced", &t);
    t.push(leads(2, 21, 2, 8));
    t.extend([w(2, 2, 6, b'b'), w(2, 2, 7, b'b')]);
    t.extend(splits(2, 2, 8, 3, b'm', 21, &l8, &x8));
    t.push(apply(2, 21, 9, 2, None, ApplyEffect::None));
    t.extend(splits(2, 21, 10, 2, b'p', 22, &x10, &val(b'p', b't', 4)));
    told("G2 and then it is traced", &t);
}
/// Is the deed that main names, where the new checks let a fault go, in the history without the fault too?
#[test]
fn y_deeds_in_the_twin() {
    for kind in [0usize, 10] {
        for from in [0u64, 20_000, 6_400_000, 6_420_000, 9_100_000, 9_120_000, 9_200_000, 9_220_000] {
            let (mut n, mut same, mut odd) = (0, 0, vec![]);
            for seed in from..from + 20_000 {
                let (f, hit) = c::mine(seed, Some(kind), true);
                if !hit || old::all(&f).is_ok() || new::all(&f).is_err() { continue; }
                let t = c::mine(seed, None, true).0;
                if old::all(&t).is_err() { continue; }
                n += 1;
                let mut x = old::Checker::new(true);
                let at = f.iter().position(|r| { x.push(r); x.verdict().is_err() });
                if at.is_some_and(|at| t.contains(&f[at])) { same += 1 } else { odd.push(seed) }
            }
            println!("Y kind {kind} from {from}: let go {n}, the record that main names is in the twin {same}, else {odd:?}");
        }
    }
}
/// Where the two forms of check 10 are apart: has the whole verdict failed by then?
#[test]
fn y_apart() {
    let mut n = [0; 4];
    let mut each = |t: Vec<TraceRecord>| {
        let (mut a, mut b) = (new::Checker::new(true), Told::default());
        for r in &t {
            a.push(r);
            b.push(r);
            if b.bad != a.verdict_of(new::Fold::GenerationsRise).is_err() {
                n[0] += 1;
                n[1] += usize::from(a.verdict().is_err());
                n[2] += usize::from(a.verdict_of(new::Fold::SplitLineage).is_err());
                n[3] += usize::from(a.ended_of(new::Fold::GenerationsRise).is_err());
                break;
            }
        }
    };
    for seed in 9_060_000..9_068_000 { each(c::mine(seed, Some(8), true).0); }
    for seed in 41_140_000..41_143_000 { each(x::gen_run(seed, Some(2)).0); }
    println!("Y apart {}: the whole verdict had failed in {}, check 18 in {}; check 10's own end fails in {}", n[0], n[1], n[2], n[3]);
}
