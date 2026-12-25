//! The third review of #319: histories and traces of its own, judged by the checks of main and the new ones.
#![allow(missing_docs, clippy::all, unused)]
use ananke_env::sim::TraceRecord;
use ananke_env::{ApplyEffect, Instant, NodeId, RangeCause, RangeRemovedCause, RangeState, RecoveredAs, TraceEvent};
use ananke_raft::apply::user_key;
use ananke_shard::{invariants as new, invariants_mid as fix, invariants_old as old};
use bytes::Bytes;
use std::collections::BTreeMap;

struct Rng(u64);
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
struct Val { s: u8, e: u8, g: u64, v: Vec<u64> }
impl Val {
    fn has(&self, k: u8) -> bool { self.s <= k && k < self.e }
}
#[derive(Clone, Debug)]
enum Entry { Write(u8), Split(u8, u64), Joint(Vec<u64>, Vec<u64>), Final(Vec<u64>), Noop }
struct Range { floor: u64, log: Vec<(Entry, u64)>, vals: BTreeMap<u64, Val>, inert: bool }
impl Range {
    fn at(&self, i: u64) -> (u64, Val) {
        self.vals.range(..=i).next_back().map(|(i, v)| (*i, v.clone())).expect("a value")
    }
    fn end(&self) -> u64 { self.floor + self.log.len() as u64 }
}
#[derive(Clone)]
struct Rep { at: u64, val: Val, change: u64, dup: bool }
fn rec(node: u64, event: TraceEvent) -> TraceRecord {
    TraceRecord { at: Instant::from_nanos(1), decided: Instant::from_nanos(1), node: Some(NodeId::new(node as u32)), event }
}
fn k(b: u8) -> Bytes { user_key(&[b]) }
fn desc(n: u64, r: u64, index: u64, applied: u64, v: &Val) -> TraceRecord {
    rec(n, TraceEvent::RangeDescriptor { range: r, index, applied, start: k(v.s), end: k(v.e), generation: v.g, voters: v.v.clone(), state: RangeState::Live })
}
fn made(n: u64, r: u64, cause: RangeCause, parent: Option<u64>, floor: u64, term: u64, v: &Val) -> TraceRecord {
    rec(n, TraceEvent::RangeCreated { range: r, cause, parent, start: k(v.s), end: k(v.e), generation: v.g, voters: v.v.clone(), floor_index: floor, floor_term: term, incarnation: 1 })
}
fn apply(n: u64, r: u64, i: u64, term: u64, key: Option<u8>, effect: ApplyEffect) -> TraceRecord {
    rec(n, TraceEvent::RaftApply { server: n, range: r, index: i, entry_term: term, hash: r * 1000 + i, key: key.map(|b| Bytes::copy_from_slice(&[b])), effect })
}
fn recovered(n: u64, r: u64, at: u64) -> TraceRecord {
    rec(n, TraceEvent::RaftRecovered { server: n, range: r, term: 2, applied: at, last_index: at, incarnation: 1, state: RecoveredAs::Neither })
}

// ---- the third review's own part ----
const HOT: [u8; 4] = [b'd', b'h', b'm', b'r'];
const KINDS: [&str; 11] = [
    "0 loses a split that is durable", "1 states a generation too many", "2 right half at the parent's generation",
    "3 writes outside its span", "4 both halves one key too far", "5 both halves one key too short",
    "6 reads outside its span", "7 the same as 4 on every node that hid it", "8 every node: left half's generation stays",
    "9 every node: right half's generation stays", "10 applies a split without its effect",
];
#[derive(Clone)]
enum E { W(u8), S(u8, u64) }
struct Log { floor: u64, ents: Vec<(E, u64)>, vals: BTreeMap<u64, Val> }
impl Log {
    fn end(&self) -> u64 { self.floor + self.ents.len() as u64 }
    fn last(&self) -> Val { self.vals.values().next_back().unwrap().clone() }
}
#[derive(Clone)]
struct Mine { at: u64, val: Val, old: Val }
fn restated(n: u64, ranges: Vec<u64>, run: u64) -> TraceRecord {
    rec(n, TraceEvent::RangesRestated { ranges, run, departed: vec![] })
}
fn crashed(n: u64) -> TraceRecord { rec(n, TraceEvent::NodeCrashed { node: NodeId::new(n as u32) }) }
fn read(n: u64, r: u64, at: u64, key: u8) -> TraceRecord {
    rec(n, TraceEvent::RaftRead { server: n, range: r, index: at, lease: false, key: Bytes::copy_from_slice(&[key]), applied: at })
}
fn splits(n: u64, r: u64, i: u64, t: u64, cut: u8, right: u64, l: &Val, x: &Val) -> Vec<TraceRecord> {
    vec![
        rec(n, TraceEvent::RangeSplit { range: r, right, key: k(cut), index: i }),
        desc(n, r, i, i, l),
        made(n, right, RangeCause::Split, Some(r), i, 1, x),
        apply(n, r, i, t, None, ApplyEffect::Took),
    ]
}
/// One entry, durable on `n`: its records, and the right half that it makes.
fn one(n: u64, r: u64, e: &(E, u64), own: &mut Mine, wrong: Option<usize>) -> (Vec<TraceRecord>, Option<(u64, Mine)>) {
    own.at += 1;
    match &e.0 {
        E::W(key) => {
            let fits = own.val.has(*key) || wrong == Some(3);
            let effect = if fits { ApplyEffect::Applied } else { ApplyEffect::OutOfSpan };
            (vec![apply(n, r, own.at, e.1, Some(*key), effect)], None)
        }
        E::S(cut, right) => {
            if wrong == Some(10) { return (vec![apply(n, r, own.at, e.1, None, ApplyEffect::None)], None); }
            let p = own.val.clone();
            let mut l = Val { s: p.s, e: *cut, g: p.g + 1, v: p.v.clone() };
            let mut x = Val { s: *cut, e: p.e, g: p.g + 1, v: p.v.clone() };
            if wrong == Some(8) { l.g = p.g }
            if wrong == Some(9) { x.g = p.g }
            own.old = p;
            own.val = l.clone();
            let records = splits(n, r, own.at, e.1, *cut, *right, &l, &x);
            (records, Some((*right, Mine { at: own.at, val: x.clone(), old: x })))
        }
    }
}
static BAD: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
/// One history of three nodes, and whether the fault came to act.
fn mine(seed: u64, fault: Option<usize>, hides: bool) -> (Vec<TraceRecord>, bool) {
    let mut g = Rng(seed.wrapping_mul(0x2545_f491_4f6c_dd1d) ^ 0x3190);
    let mut out = Vec::new();
    let mut hit = false;
    let first = Val { s: b'a', e: b'z', g: 1, v: vec![1, 2, 3] };
    let mut logs: BTreeMap<u64, Log> = BTreeMap::new();
    logs.insert(2, Log { floor: 0, ents: vec![], vals: [(0, first.clone())].into() });
    let mut have: Vec<BTreeMap<u64, Mine>> = vec![BTreeMap::new(); 4];
    let mut run = [0u64, 1, 2, 3];
    for n in 1..=3u64 {
        out.push(made(n, 2, RangeCause::Bootstrap, None, 0, 0, &first));
        have[n as usize].insert(2, Mine { at: 0, val: first.clone(), old: first.clone() });
        out.push(restated(n, vec![2], n));
    }
    let w = [2 + g.of(8), 1 + g.of(3), 2 + g.of(12), g.of(3), g.of(2)];
    let hide = [5, 20, 50, 80][g.of(4) as usize];
    let again = [0, 30, 70][g.of(3) as usize];
    let stray = [0, 20, 40][g.of(3) as usize];
    let slow = g.of(4);
    let steps = 20 + g.of(90);
    let bad = 1 + g.of(3);
    let from = 2 + g.of(steps / 2);
    BAD.store(bad, std::sync::atomic::Ordering::SeqCst);
    let tail = g.of(4);
    let (mut term, mut id, mut lease, mut runs) = (1u64, 10u64, 0u64, 3u64);
    let total: u64 = w.iter().sum();
    for now in 0..steps + if tail == 0 { 0 } else { 250 } {
        let d: [u64; 8] = std::array::from_fn(|_| g.next());
        let tailing = now >= steps;
        let broken = fault.is_some() && now >= from;
        let (mut what, mut act) = (d[0] % total, 0usize);
        while act < 4 && what >= w[act] { what -= w[act]; act += 1; }
        if tailing { act = 2 }
        let ids: Vec<u64> = logs.keys().copied().filter(|r| have.iter().any(|h| h.contains_key(r))).collect();
        let n = 1 + d[1] % 3;
        let me = n as usize;
        match act {
            0 => {
                let key = if d[2] % 5 == 0 { b'a' + (d[3] % 25) as u8 } else { HOT[(d[3] % 4) as usize] };
                let owner = ids.iter().copied().find(|r| logs[r].last().has(key));
                let r = match owner { Some(r) if d[4] % 100 >= stray => r, _ => ids[(d[5] % ids.len() as u64) as usize] };
                logs.get_mut(&r).unwrap().ents.push((E::W(key), term));
            }
            1 => {
                let wide: Vec<u64> = ids.iter().copied().filter(|r| { let v = logs[r].last(); v.e - v.s >= 5 }).collect();
                if wide.is_empty() || logs.len() > 9 { continue; }
                let r = wide[(d[2] % wide.len() as u64) as usize];
                let v = logs[&r].last();
                let hot = HOT[(d[3] % 4) as usize] + u8::from(d[4] % 3 == 0);
                let cut = if v.s + 2 <= hot && hot + 2 <= v.e { hot } else { v.s + 2 + (d[3] % u64::from(v.e - v.s - 4)) as u8 };
                let holders: Vec<u64> = (1..4).filter(|n| have[*n as usize].contains_key(&r)).collect();
                let l = holders[(d[5] % holders.len() as u64) as usize];
                term += 1;
                id += 1;
                lease += 1;
                out.push(rec(l, TraceEvent::RangeIdsLeased { node: l, run: run[l as usize], first: id, last: id, index: lease }));
                out.push(rec(l, TraceEvent::RaftLeader { server: l, range: r, term, last_index: logs[&r].end() }));
                let log = logs.get_mut(&r).unwrap();
                log.ents.push((E::S(cut, id), term));
                let at = log.end();
                log.vals.insert(at, Val { s: v.s, e: cut, g: v.g + 1, v: v.v.clone() });
                logs.insert(id, Log { floor: at, ents: vec![], vals: [(at, Val { s: cut, e: v.e, g: v.g + 1, v: v.v.clone() })].into() });
            }
            2 => {
                if !tailing && n == slow && d[2] % 5 != 0 { continue; }
                if tailing && tail == 1 && n != 1 + seed % 3 { continue; }
                let behind: Vec<u64> = have[me].iter().filter(|(r, m)| m.at < logs[*r].end()).map(|(r, _)| *r).collect();
                if behind.is_empty() { continue; }
                let r = behind[(d[3] % behind.len() as u64) as usize];
                let (mut told, mut halves) = (vec![], None);
                for _ in 0..1 + d[4] % 3 {
                    let mut own = have[me][&r].clone();
                    let Some(entry) = logs[&r].ents.get((own.at - logs[&r].floor) as usize).cloned() else { break };
                    let wrong = fault.filter(|f| broken && (*f == 8 || *f == 9 || ((*f == 3 || *f == 10) && n == bad)));
                    let outside = matches!(entry.0, E::W(key) if !own.val.has(key));
                    hit |= wrong.is_some_and(|f| if f == 3 { outside } else { matches!(entry.0, E::S(..)) });
                    let (records, right) = one(n, r, &entry, &mut own, wrong);
                    have[me].insert(r, own);
                    halves = right.as_ref().map(|(x, _)| *x);
                    if let Some((x, m)) = right { have[me].insert(x, m); }
                    told.push(records);
                }
                let lost = hides && !tailing && d[5] % 100 < hide;
                if lost { told.pop(); }
                out.extend(told.into_iter().flatten());
                if !lost { continue; }
                let rounds = 1 + if d[7] % 100 < again { 1 + d[7] / 100 % 2 } else { 0 };
                for round in 0..rounds {
                    out.push(crashed(n));
                    if broken && round == 0 && (n == bad && !hit || fault == Some(7)) {
                        match (fault, halves) {
                            (Some(0), Some(x)) => {
                                let m = have[me].get_mut(&r).unwrap();
                                m.val = m.old.clone();
                                have[me].remove(&x);
                                hit = true;
                            }
                            (Some(1), _) => { have[me].get_mut(&r).unwrap().val.g += 1; hit = true; }
                            (Some(2), Some(x)) => { have[me].get_mut(&x).unwrap().val.g -= 1; hit = true; }
                            (Some(4 | 7), Some(x)) => {
                                have[me].get_mut(&r).unwrap().val.e += 1;
                                have[me].get_mut(&x).unwrap().val.s += 1;
                                hit = true;
                            }
                            (Some(5), Some(x)) => {
                                have[me].get_mut(&r).unwrap().val.e -= 1;
                                have[me].get_mut(&x).unwrap().val.s -= 1;
                                hit = true;
                            }
                            _ => {}
                        }
                    }
                    runs += 1;
                    run[me] = runs;
                    for (r, m) in &have[me] {
                        out.push(recovered(n, *r, m.at));
                        out.push(desc(n, *r, m.at, m.at, &m.val));
                    }
                    out.push(restated(n, have[me].keys().copied().collect(), runs));
                }
            }
            3 => {
                let held: Vec<u64> = have[me].keys().copied().collect();
                let r = held[(d[2] % held.len() as u64) as usize];
                let m = &have[me][&r];
                let wrong = broken && fault == Some(6) && n == bad;
                let fit: Vec<u8> = HOT.iter().copied().filter(|key| m.val.has(*key) != wrong).collect();
                if fit.is_empty() { continue; }
                hit |= wrong;
                out.push(read(n, r, m.at, fit[(d[3] % fit.len() as u64) as usize]));
            }
            _ => {
                let giver = 1 + (n + d[2] % 2) % 3;
                let theirs: Vec<(u64, Mine)> = have[giver as usize].iter().map(|(r, m)| (*r, m.clone())).collect();
                let (r, m) = theirs[(d[3] % theirs.len() as u64) as usize].clone();
                let meets = |v: &Val| v.s < m.val.e && m.val.s < v.e;
                if have[me].iter().any(|(of, own)| *of != r && meets(&own.val)) { continue; }
                match have[me].get(&r) {
                    Some(own) if own.at < m.at => {
                        out.push(recovered(n, r, m.at));
                        out.push(desc(n, r, m.at, m.at, &m.val));
                    }
                    Some(_) => continue,
                    None => out.push(made(n, r, RangeCause::Snapshot, None, m.at, 1, &m.val)),
                }
                have[me].insert(r, m);
            }
        }
    }
    (out, hit)
}
fn cut(words: &str, n: usize) -> String { words.chars().take(n).collect() }
fn count() -> u64 { std::env::var("ANANKE_SEEDS").ok().and_then(|n| n.parse().ok()).unwrap_or(1_000) * 40 }

#[test]
fn a_without_a_crash_both_pass() {
    let mut failed = 0;
    for seed in 6_300_000..6_302_000 {
        let (t, _) = mine(seed, None, false);
        let (a, b) = (old::all(&t), new::all(&t));
        if a.is_err() || b.is_err() {
            failed += 1;
            if failed < 5 { println!("sane {seed}: main {}, new {}", cut(&format!("{a:?}"), 260), cut(&format!("{b:?}"), 260)); }
        }
    }
    println!("sane: {failed} of 2000 histories without a crash fail");
}

#[test]
fn b_correct_histories() {
    let (mut o, mut w, mut worse, mut early, mut records) = (0, 0, 0, 0, 0);
    let mut repaired = [0usize; 2];
    let (mut waits, mut by) = ([0usize; 4], BTreeMap::<String, usize>::new());
    for seed in 6_400_000..6_400_000 + count() {
        let (t, _) = mine(seed, None, true);
        records += t.len();
        let (a, b) = (old::all(&t), new::all(&t));
        let c = fix::all(&t);
        repaired[0] += usize::from(c.is_err());
        repaired[1] += usize::from(a.is_ok() && c.is_err());
        o += usize::from(a.is_err());
        w += usize::from(b.is_err());
        if let Err(words) = &b { *by.entry(cut(words, 24)).or_default() += 1; }
        if a.is_ok() && b.is_err() {
            worse += 1;
            if worse < 4 { println!("NEW FAILS WHERE MAIN PASSES, seed {seed}: {b:?}"); }
        }
        for (place, (_, n)) in new::folded(&t).waited().iter().enumerate() { waits[place] += usize::from(*n > 0); }
        let (mut x, mut y) = (old::Checker::new(true), new::Checker::new(true));
        for (i, r) in t.iter().enumerate() {
            x.push(r);
            y.push(r);
            if x.verdict().is_err() { break; }
            if y.ended().is_err() && x.ended().is_ok() {
                early += 1;
                if early < 4 { println!("AT RECORD {i}, seed {seed}: {:?}", y.ended()); }
                break;
            }
        }
    }
    println!("correct: {} histories, {records} records; main fails {o}, new fails {w}, new alone {worse}; ended at a record, new alone {early}; histories where 9, 10, 18, 19 waited {waits:?}; new by {by:?}; repaired form fails, and alone {repaired:?}", count());
}

#[test]
fn c_wrong_histories() {
    for (kind, name) in KINDS.iter().enumerate() {
        let (mut acted, mut o, mut w, mut lost, mut real, mut more, mut cuts) = (0, 0, 0, 0, 0, 0, 0);
        let mut ten = [0usize; 3];
        let mut still = 0;
        for seed in 6_400_000..6_400_000 + count() / 2 {
            let (f, hit) = mine(seed, Some(kind), true);
            if !hit { continue; }
            acted += 1;
            let (a, b) = (old::all(&f), new::all(&f));
            o += usize::from(a.is_err());
            w += usize::from(b.is_err());
            more += usize::from(a.is_ok() && b.is_err());
            let (t, _) = mine(seed, None, true);
            let twin = old::all(&t).is_ok();
            let (x10, y10) = (old::folded(&f).verdict_of(old::Fold::GenerationsRise).is_err(), new::folded(&f).ended_of(new::Fold::GenerationsRise).is_err());
            ten[0] += usize::from(x10);
            ten[1] += usize::from(y10);
            if x10 && !y10 && old::folded(&t).verdict_of(old::Fold::GenerationsRise).is_ok() {
                ten[2] += 1;
                if ten[2] < 3 { println!("  only main's check 10, twin right, kind {kind} seed {seed}, new whole: {}", cut(&format!("{b:?}"), 150)); }
            }
            if a.is_err() && b.is_ok() {
                lost += 1;
                real += usize::from(twin);
                ten[2] += 0;
                still += usize::from(twin && fix::all(&f).is_ok());
                if twin && real < 4 { println!("LOST, kind {kind} seed {seed}: main {}", cut(&format!("{a:?}"), 260)); }
            }
            if twin {
                let (mut x, mut y) = (old::Checker::new(true), new::Checker::new(true));
                for (i, r) in f.iter().enumerate() {
                    x.push(r);
                    y.push(r);
                    if x.ended().is_err() && y.ended().is_ok() {
                        cuts += 1;
                        if cuts < 3 { println!("LOST AT RECORD {i} of {}, kind {kind} seed {seed}: main {}", f.len(), cut(&format!("{:?}", x.ended()), 260)); }
                        break;
                    }
                }
            }
        }
        println!("{name}: acted {acted}; main fails {o}, new {w}, new alone {more}; main alone {lost}, of them with a twin that main passes {real} and with the repaired form {still}, cut at a record {cuts}; check 10: main {}, new {}, main alone with a right twin {}", ten[0], ten[1], ten[2]);
    }
}

// ---- by hand ----
fn val(s: u8, e: u8, g: u64) -> Val { Val { s, e, g, v: vec![1, 2, 3] } }
fn begun() -> Vec<TraceRecord> {
    let first = val(b'a', b'z', 1);
    let mut t: Vec<TraceRecord> = (1..=3).map(|n| made(n, 2, RangeCause::Bootstrap, None, 0, 0, &first)).collect();
    t.extend((1..=3).map(|n| restated(n, vec![2], n)));
    t.extend((1..=4).flat_map(|i| (1..=3).map(move |n| apply(n, 2, i, 1, Some(b'b'), ApplyEffect::Applied))));
    t.push(rec(3, TraceEvent::RangeIdsLeased { node: 3, run: 3, first: 11, last: 12, index: 1 }));
    t.push(rec(3, TraceEvent::RaftLeader { server: 3, range: 2, term: 2, last_index: 4 }));
    t
}
/// Node 3 comes back at index `at` of range 2 with `left`, and with range 11 as `right` where it has it.
fn back(at: u64, left: &Val, right: Option<&Val>) -> Vec<TraceRecord> {
    let mut t = vec![crashed(3), recovered(3, 2, at)];
    t.extend(right.map(|_| recovered(3, 11, 5)));
    t.push(desc(3, 2, at, at, left));
    t.extend(right.map(|x| desc(3, 11, 5, 5, x)));
    t.push(restated(3, if right.is_some() { vec![2, 11] } else { vec![2] }, 4));
    t
}
fn w(n: u64, r: u64, i: u64, key: u8) -> TraceRecord { apply(n, r, i, 2, Some(key), ApplyEffect::Applied) }
fn show(name: &str, wrong: bool, t: &[TraceRecord]) {
    let (a, b) = (old::all(t), new::all(t));
    let mark = match (wrong, a.is_err(), b.is_err()) { (true, true, false) => "LOST", (false, false, true) => "NEW FAILS A RIGHT RUN", _ => "ok" };
    println!("hand {mark}: {name} ({}): main {} | new {}", if wrong { "wrong" } else { "right" }, cut(&format!("{a:?}"), 170), cut(&format!("{b:?}"), 230));
}

#[test]
fn d_by_hand() {
    let (l, x) = (val(b'a', b'm', 2), val(b'm', b'z', 2));
    let split = |n: u64| splits(n, 2, 5, 2, b'm', 11, &l, &x);
    let join = |parts: &[Vec<TraceRecord>]| -> Vec<TraceRecord> { parts.concat() };
    // A former owner writes a key again after its new owner did. It states a generation of its own making.
    let lie = val(b'a', b'z', 3);
    show("the new owner wrote p, then node 3 writes it in range 2 by a lie of generation 3; all traced", true,
        &join(&[begun(), split(1), vec![w(1, 11, 6, b'p')], back(5, &lie, None), vec![w(3, 2, 6, b'p')], split(2)]));
    show("the same, and node 1's split and the new owner's write come from its own statement", true,
        &join(&[begun(), vec![crashed(1), recovered(1, 2, 5), recovered(1, 11, 5), desc(1, 2, 5, 5, &l), desc(1, 11, 5, 5, &x), restated(1, vec![2, 11], 5), w(1, 11, 6, b'p')],
            back(5, &lie, None), vec![w(3, 2, 6, b'p')], split(2)]));
    // The right statement, and a write that does not follow from it.
    show("node 3 states the split and writes p in range 2 all the same, after range 11 did; then the split is traced", true,
        &join(&[begun(), back(5, &l, Some(&x)), vec![w(3, 11, 6, b'p'), w(3, 2, 6, b'p')], split(1)]));
    show("the same in the other order", true,
        &join(&[begun(), back(5, &l, Some(&x)), vec![w(3, 2, 6, b'p'), w(3, 11, 6, b'p')], split(1)]));
    show("a right half at the parent's generation writes p after the parent did; the split is never traced", true,
        &join(&[begun(), vec![w(1, 2, 4, b'p')], back(5, &l, Some(&val(b'm', b'z', 1))), vec![w(3, 11, 6, b'p')]]));
    // Node 1 applies the split without its effect, and writes p in range 2 behind it. Its twin refuses p.
    let without = |right: bool, crash: bool| {
        let mut t = begun();
        if right { t.extend(split(1)); t.push(apply(1, 2, 6, 2, Some(b'p'), ApplyEffect::OutOfSpan)); }
        else { t.push(apply(1, 2, 5, 2, None, ApplyEffect::None)); t.push(w(1, 2, 6, b'p')); }
        if crash { t.extend(back(5, &l, Some(&x))) } else { t.extend(split(3)) }
        t.push(w(3, 11, 6, b'p'));
        t.extend(split(2));
        t.push(apply(2, 2, 6, 2, Some(b'p'), ApplyEffect::OutOfSpan));
        t
    };
    show("node 1 applies the split without its effect and writes p in range 2; node 3's right half writes p by its statement; node 2 traces the split", true, &without(false, true));
    show("its twin: node 1 applies the split and refuses p", false, &without(true, true));
    show("the fault again, and node 3 does not crash", true, &without(false, false));
    println!("raft on the fault: {:?}; the repaired form: {:.230}; on its twin: {:?}", { let t = without(false, true); ananke_raft::invariants::all(t.iter().map(|r| ananke_raft::invariants::Traced::new(r.node.map(|n| u64::from(n.get())), &r.event))) }, format!("{:?}", fix::all(&without(false, true))), fix::all(&without(true, true)));
    // Only one of two statements lands. Node 3 comes back twice, the second time past a change that nobody traces.
    let l3 = val(b'a', b'g', 3);
    let second = |last: &Val| join(&[begun(), back(5, &l, Some(&x)), vec![w(3, 2, 6, b'b')], back(8, last, Some(&x)), vec![w(3, 2, 9, b'b')], split(1)]);
    show("node 3 comes back at 5 and at 8, the split at 5 is traced and the change at 8 is not; writes of b", false, &second(&l3));
    show("the same, and range 2's next owner of b is node 1 at index 10 by the map", true,
        &join(&[second(&l3), vec![w(1, 2, 6, b'b'), w(1, 2, 7, b'c'), w(1, 2, 8, b'c'), w(1, 2, 10, b'b')]]));
    // Right runs.
    show("three writes of b by one statement, a write by range 11, then the split from node 1", false,
        &join(&[begun(), back(5, &l, Some(&x)), vec![w(3, 2, 6, b'b'), w(3, 2, 7, b'b'), w(3, 2, 8, b'b'), w(3, 11, 6, b'p')], split(1)]));
    show("the same writes in range 2 alone, cut before the split is traced", false,
        &join(&[begun(), back(5, &l, Some(&x)), vec![w(3, 2, 6, b'b'), w(3, 2, 7, b'b'), w(3, 2, 8, b'b')]]));
    show("node 3 writes b at 6 by its statement; the first trace of 5 is node 1's, and 7 is node 2's by its own statement", false,
        &join(&[begun(), back(5, &l, Some(&x)), vec![w(3, 2, 6, b'b')],
            vec![crashed(2), recovered(2, 2, 6), recovered(2, 11, 5), desc(2, 2, 6, 6, &l), desc(2, 11, 5, 5, &x), restated(2, vec![2, 11], 6), w(2, 2, 7, b'b')], split(1), vec![w(1, 2, 6, b'b'), w(1, 2, 7, b'b')]]));
}

/// What waiting costs: node 3 writes `w` times by a statement, node 1 traces the split, and then range 2 changes `c` times.
#[test]
fn e_cost() {
    let (l, x) = (val(b'a', b'm', 2), val(b'm', b'z', 2));
    let time = |f: &dyn Fn()| { let t = std::time::Instant::now(); f(); t.elapsed().as_secs_f64() * 1e3 };
    for (writes, changes) in [(100u64, 100u64), (1_000, 100), (10_000, 100), (1_000, 1_000), (10_000, 1_000)] {
        let run = |hidden: bool| {
            let mut t = begun();
            if hidden { t.extend(back(5, &l, Some(&x))) } else { t.extend(splits(3, 2, 5, 2, b'm', 11, &l, &x)) }
            t.extend((0..writes).map(|i| apply(3, 2, 6 + i, 2, Some(b'p'), ApplyEffect::OutOfSpan)));
            t.extend(splits(1, 2, 5, 2, b'm', 11, &l, &x));
            for c in 0..changes {
                let i = 6 + writes + c;
                t.push(desc(3, 2, i, i, &val(b'a', b'm', 3 + c)));
                t.push(apply(3, 2, i, 2, None, ApplyEffect::None));
            }
            t
        };
        let (h, s) = (run(true), run(false));
        let waited = new::folded(&h).waited()[0].1;
        println!("cost: {writes} deeds, {changes} changes, {} records, {waited} waited: new {:.1} ms where they wait ({}), new {:.1} ms and main {:.1} ms where none does",
            h.len(), time(&|| { let _ = new::all(&h); }), if new::all(&h).is_ok() { "right" } else { "fails" }, time(&|| { let _ = new::all(&s); }), time(&|| { let _ = old::all(&s); }));
    }
}

/// Whose deed main names in what the new checks let go, where main passes the twin.
#[test]
fn f_whose() {
    for kind in [0usize, 10] {
        let mut whose = BTreeMap::<String, Vec<u64>>::new();
        for seed in 6_400_000..6_400_000 + count() / 2 {
            let (f, hit) = mine(seed, Some(kind), true);
            let bad = BAD.load(std::sync::atomic::Ordering::SeqCst);
            if !hit || old::all(&f).is_ok() || new::all(&f).is_err() || old::all(&mine(seed, None, true).0).is_err() { continue; }
            let mut x = old::Checker::new(true);
            let at = f.iter().position(|r| { x.push(r); x.verdict().is_err() }).unwrap_or(f.len() - 1);
            let node = f[at].node.map_or(0, |n| u64::from(n.get()));
            // The same deed judged with every change traced before it: is it right?
            let mut all: Vec<TraceRecord> = f.iter().filter(|r| matches!(r.event, TraceEvent::RangeCreated { cause: RangeCause::Split | RangeCause::Bootstrap, .. }) || matches!(r.event, TraceEvent::RangeDescriptor { index, applied, .. } if index == applied)).cloned().collect();
            let _ = &mut all;
            let what = match &f[at].event { TraceEvent::RaftApply { effect, .. } => format!("apply {effect:?}"), TraceEvent::RaftRead { .. } => "read".into(), _ => "other".into() };
            let words = x.verdict().err().unwrap_or_default();
            whose.entry(format!("{} by the {} node: {what}", words.split(':').next().unwrap_or(""), if node == bad { "wrong" } else { "right" })).or_default().push(seed);
        }
        for (what, seeds) in &whose { println!("whose, kind {kind}: {} {what}, e.g. {:?}", seeds.len(), &seeds[..seeds.len().min(4)]); }
    }
}

/// What the new checks fail in a correct history, by the words without the numbers and the keys.
#[test]
fn g_classes() {
    let mut by = BTreeMap::<String, (usize, usize, Vec<u64>)>::new();
    for seed in 6_400_000..6_400_000 + count() {
        let (t, _) = mine(seed, None, true);
        let Err(words) = new::all(&t) else { continue };
        let (mut plain, mut quoted) = (String::new(), false);
        for c in words.chars() {
            if c == '"' { quoted = !quoted; continue; }
            if quoted { continue; }
            if c.is_ascii_digit() { if !plain.ends_with('#') { plain.push('#'); } } else { plain.push(c); }
        }
        let class = format!("{} {}", if words.contains("judged where the run ends") { "[end]" } else { "[at once]" }, cut(&plain, 95));
        let entry = by.entry(class).or_default();
        entry.0 += 1;
        entry.1 += usize::from(old::all(&t).is_ok());
        if entry.2.len() < 3 { entry.2.push(seed); }
    }
    for (class, (n, right, seeds)) in by { println!("class {n:5} ({right} that main passes) {class} {seeds:?}"); }
}
/// The one history whose named deed is of the node with the fault: what main names, and the range's records.
#[test]
fn h_seed_6416252() {
    let (f, _) = mine(6416252, Some(10), true);
    let (mut x, mut at) = (old::Checker::new(true), None);
    for (i, r) in f.iter().enumerate() {
        x.push(r);
        if x.verdict().is_err() { at = Some(i); break; }
    }
    let at = at.unwrap();
    println!("one: main at record {at} of {}: {}", f.len(), cut(&x.verdict().unwrap_err(), 120));
    println!("one: bad node {}; new {:?}; new's own ends {:?}", { let mut g = Rng(6416252u64.wrapping_mul(0x2545_f491_4f6c_dd1d) ^ 0x3190); for _ in 0..13 { g.next(); } 0 }, new::all(&f).is_ok(), new::folded(&f).ends().iter().filter(|(_, e)| e.is_err()).count());
    let TraceEvent::RaftApply { range: of, key: Some(key), .. } = &f[at].event else { panic!() };
    let letter = |b: &Bytes| *b.last().unwrap() as char;
    for (i, r) in f.iter().enumerate() {
        let n = r.node.map_or(0, |n| n.get());
        let line = match &r.event {
            TraceEvent::NodeCrashed { .. } => "crash".to_string(),
            TraceEvent::RangeDescriptor { range, index, generation, start, end, .. } if true => format!("value of {range} {index} g{generation} {}..{}", letter(start), letter(end)),
            TraceEvent::RangeCreated { range, cause, floor_index, generation, start, end, .. } if true => format!("created {range} {cause:?} {floor_index} g{generation} {}..{}", letter(start), letter(end)),
            TraceEvent::RangeSplit { range, right, key, index } => format!("split of {range} at {index}, key {}, right {right}", letter(key)),
            TraceEvent::RaftRecovered { range, applied, .. } => format!("recovered {range} at {applied}"),
            TraceEvent::RaftApply { range, index, key: k, effect, .. } if (k.is_none() || k.as_ref() == Some(key)) => format!("apply {range}@{index} {:?} {}", effect, k.as_ref().map_or('-', letter)),
            _ => continue,
        };
        if i <= at + 90 { println!("one: {i} node {n} range {of}: {line}"); }
    }
}

/// Every history that kind 10 lets go where main passes the twin and main names a deed of the wrong node.
#[test]
fn i_whose_of_the_wrong_node() {
    for from in [0u64, 6_400_000, 9_100_000, 9_200_000] { let mut n = [0; 3]; for seed in from..from + 40_000 {
        let (f, hit) = mine(seed, Some(10), true);
        let bad = BAD.load(std::sync::atomic::Ordering::SeqCst);
        if !hit || old::all(&f).is_ok() || new::all(&f).is_err() || old::all(&mine(seed, None, true).0).is_err() { continue; }
        n[0] += 1;
        let mut x = old::Checker::new(true);
        let Some(at) = f.iter().position(|r| { x.push(r); x.verdict().is_err() }) else { n[2] += 1; continue };
        if f[at].node.map_or(0, |n| u64::from(n.get())) == bad { n[1] += 1; println!("two: seed {seed}, bad node {bad}, record {at} of {}: {}", f.len(), cut(&x.verdict().unwrap_err(), 150)); }
    } println!("two: from {from}: let go {}, named at the wrong node {}, named at the end only {}", n[0], n[1], n[2]); }
}
