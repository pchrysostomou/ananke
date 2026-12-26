//! revl3: the folds of fbc24488 (crates old-raft, old-shard) beside the new ones, on drawn runs.
use ananke_env::sim::TraceRecord;
use ananke_env::{ApplyEffect, Instant, NodeId, RangeCause, RangeRemovedCause, RangeState, RemovalKept, TraceEvent as E};
use ananke_raft::store::KeyPrefix;
use bytes::Bytes;
use std::collections::{BTreeMap, BTreeSet};
struct D(u64);
impl D {
    fn n(&mut self, m: u64) -> u64 { self.0 ^= self.0 << 13; self.0 ^= self.0 >> 7; self.0 ^= self.0 << 17; (self.0 >> 11) % m }
    fn p(&mut self, of: u64) -> bool { self.n(100) < of }
}
fn key(n: u64) -> Bytes { match n { 0 => Bytes::new(), 9 => Bytes::from_static(&[255; 3]), n => Bytes::from(vec![b'a' + n as u8]) } }
#[derive(Clone)]
struct R { s: u64, e: u64, g: u64, i: u64, old: Vec<(u64, u64, u64, u64)> }
struct W { d: D, wild: u64, cut: u64, t: u64, out: Vec<TraceRecord>, r: BTreeMap<u64, R>, down: BTreeSet<u64>, next: u64, inc: u64, log: BTreeMap<(u64, u64), u64>, term: BTreeMap<u64, u64>, ids: u64 }
impl W {
    fn say(&mut self, node: u64, event: E) {
        if self.d.p(70) { self.t += 1; }
        let at = Instant::from_nanos(self.t);
        if self.d.p(self.wild / 4) { return; }
        self.out.push(TraceRecord { at, decided: at, node: Some(NodeId::new(node as u32)), event });
    }
    /// Says the records in turn. A crash can cut them.
    fn act(&mut self, node: u64, events: Vec<E>) -> bool {
        for event in events {
            self.say(node, event);
            if self.d.p(self.cut) { self.say(node, E::NodeCrashed { node: NodeId::new(node as u32) }); self.down.insert(node); return false; }
        }
        true
    }
    fn span(&mut self) -> (u64, u64) { let (a, b) = (self.d.n(10), self.d.n(10)); if self.d.p(12) { (a, b) } else { (a.min(b), a.max(b).max(a.min(b) + 1).min(9)) } }
    fn any(&mut self) -> u64 { let all: Vec<u64> = self.r.keys().copied().collect(); all[self.d.n(all.len() as u64) as usize] }
    fn voters(&mut self) -> Vec<u64> { if self.d.p(self.wild) { vec![1, 4] } else { vec![1, 2, 3] } }
    fn made(&mut self, range: u64, cause: RangeCause, parent: Option<u64>, floor: u64) -> E {
        let r = self.r[&range].clone(); self.inc += 1;
        E::RangeCreated { range, cause, parent, start: key(r.s), end: key(r.e), generation: r.g, voters: self.voters(), floor_index: floor, floor_term: 1, incarnation: self.inc }
    }
    fn stated(&mut self, range: u64, on: bool) -> E {
        let r = self.r[&range].clone();
        let (mut s, mut e, mut g, mut i) = (r.s, r.e, r.g, r.i);
        if !r.old.is_empty() && self.d.p(25) { (s, e, g, i) = r.old[self.d.n(r.old.len() as u64) as usize]; }
        let mut applied = i + if self.d.p(30) { self.d.n(4) } else { 0 };
        if self.d.p(self.wild) { applied = self.d.n(12); }
        if self.d.p(self.wild) { (s, e) = self.span(); }
        if self.d.p(self.wild) { g = 1 + self.d.n(5); }
        E::RangeDescriptor { range, index: if on { i } else { applied }, applied, start: key(s), end: key(e), generation: g, voters: self.voters(), state: RangeState::Live }
    }
    fn split(&mut self) {
        let p = self.any(); let was = self.r[&p].clone();
        if was.e < was.s + 2 { return; }
        let k = was.s + 1 + self.d.n(was.e - was.s - 1);
        let right = if self.d.p(self.wild / 2) { self.any() } else { self.next += 1; self.next };
        let index = was.i + 1 + self.d.n(2);
        let now = R { s: was.s, e: k, g: was.g + 1, i: index, old: [was.old.clone(), vec![(was.s, was.e, was.g, was.i)]].concat() };
        self.r.insert(p, now);
        if right != p { self.r.insert(right, R { s: k, e: was.e, g: was.g + 1, i: 0, old: vec![] }); }
        for node in [1, 2, 3, 4] {
            if self.down.contains(&node) || self.d.p(30) { continue; }
            let mut all = vec![E::RangeSplit { range: p, right, key: key(k), index }];
            let d = self.stated(p, true); if self.d.p(92) { all.push(d); }
            let c = self.made(right, RangeCause::Split, Some(p), 0);
            let c = if let E::RangeCreated { range, cause, parent, start, end, generation, voters, incarnation, .. } = c { E::RangeCreated { range, cause, parent, start, end, generation, voters, floor_index: index, floor_term: 1, incarnation } } else { c };
            if self.d.p(85) { all.push(c); }
            all.push(E::RaftApply { server: node, range: p, index, entry_term: 1, hash: 1, key: None, effect: ApplyEffect::Took });
            self.act(node, all);
            if self.d.p(15) { self.restart(); }
        }
    }
    fn restart(&mut self) {
        let node = 1 + self.d.n(4);
        if !self.d.p(10) { self.say(node, E::NodeCrashed { node: NodeId::new(node as u32) }); }
        if self.d.p(20) { self.down.insert(node); return; }
        let (mut all, mut named) = (vec![], vec![]);
        if self.d.p(8) { all.push(E::RaftRefused { server: node, reason: "x".into() }); }
        for range in self.r.keys().copied().collect::<Vec<_>>() {
            if self.d.p(25) { continue; }
            if self.d.p(92) { named.push(range); }
            let d = self.stated(range, false);
            all.push(E::RaftRecovered { server: node, range, term: 1, applied: 1, last_index: 1, incarnation: self.inc, state: ananke_env::RecoveredAs::Neither });
            all.push(d);
        }
        let departed = if self.d.p(25) { vec![(self.any(), 1 + self.d.n(4))] } else { vec![] };
        all.push(E::RangesRestated { ranges: named, run: self.d.n(9), departed });
        if self.act(node, all) { self.down.remove(&node); }
    }
    fn install(&mut self) {
        let (range, node) = (self.any(), 1 + self.d.n(4)); let r = self.r[&range].clone();
        let log = KeyPrefix::group(range).span();
        let (s, e) = if self.d.p(self.wild) { self.span() } else { (r.s, r.e) };
        let mut all = vec![E::SpanInstalled { manifest: 1, spans: vec![(log.start, log.end), (key(s), key(e))], seq: 1, removed: vec![], rewritten: vec![], added: vec![(1, key(s), key(e))], repair: None }];
        let c = if self.d.p(50) { self.made(range, RangeCause::Snapshot, None, r.i) } else { self.stated(range, true) };
        all.push(c);
        let at = r.i + self.d.n(3);
        all.insert(1 + self.d.n(2) as usize, E::RaftSnapshot { server: node, range, last_index: at, last_term: 1, taken: false });
        self.act(node, all);
    }
    fn raft(&mut self) {
        let range = self.any(); let server = 1 + self.d.n(3); let node = server;
        let term = *self.term.entry(range).or_insert(1); let last = self.log.get(&(range, server)).copied().unwrap_or(0);
        let hash = |i: u64, t: u64| i * 7 + t; let bad = self.d.p(self.wild / 4);
        match self.d.n(12) {
            0 => { self.term.insert(range, term + 1); let lead = (term + 1) % 3 + 1; self.say(lead, E::RaftLeader { server: lead, range, term: term + 1, last_index: 1 }); }
            1 => { let from = 1 + self.d.n(last + 1); self.log.insert((range, server), from - 1); self.say(node, E::RaftTruncate { server, range, from_index: from }); }
            2 => self.say(node, E::RaftSnapshot { server, range, last_index: self.log.get(&(range, server)).copied().unwrap_or(1).max(1), last_term: 1 + u64::from(bad), taken: true }),
            3 => { let role = if self.d.p(50) { "leader" } else { "follower" }; self.say(node, E::RaftTerm { server, range, term, role, received: None }); }
            4..=6 => { let index = if last == 0 { 1 } else { 1 + self.d.n(last + 1) }; let lead = term % 3 + 1; self.say(lead, E::RaftCommit { server: lead, range, term, index }); }
            _ => { let index = if self.d.p(20) { 1 + self.d.n(last + 1) } else { last + 1 }; self.log.insert((range, server), index.max(last));
                let t = if self.d.p(80) { 1 } else { term }; self.say(node, E::RaftAppend { server, range, index, entry_term: t, hash: hash(index, t) + u64::from(bad) }); }
        }
    }
}
fn run(seed: u64) -> Vec<TraceRecord> {
    let mut d = D(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1); for _ in 0..4 { d.n(2); }
    let (wild, cut) = ([0, 3, 8, 30][d.n(4) as usize], [0, 4, 15][d.n(3) as usize]);
    let mut w = W { d, wild, cut, t: 0, out: vec![], r: BTreeMap::new(), down: BTreeSet::new(), next: 5, inc: 100, log: BTreeMap::new(), term: BTreeMap::new(), ids: 6 };
    let edges = [vec![0, 5, 9], vec![1, 9], vec![0, 3, 6, 9], vec![1, 4, 8]][w.d.n(4) as usize].clone();
    for (at, pair) in edges.windows(2).enumerate() {
        let range = 2 + at as u64; let (mut s, e) = (pair[0], pair[1]);
        if w.d.p(wild / 2) { s = w.d.n(e + 1); }
        w.r.insert(range, R { s, e, g: 1, i: 0, old: vec![] });
        for node in [1, 2, 3] { if w.d.p(95) { let c = w.made(range, RangeCause::Bootstrap, None, 0); w.say(node, c); } }
    }
    if !w.d.p(20) { for node in [1, 2, 3] { let ranges = w.r.keys().copied().collect(); w.say(node, E::RangesRestated { ranges, run: node, departed: vec![] }); } }
    for _ in 0..6 + w.d.n(30) {
        match w.d.n(20) {
            0..=4 => w.split(),
            5..=8 => w.restart(),
            9 | 10 => w.install(),
            11 => { let (range, node) = (w.any(), 1 + w.d.n(4)); let g = 1 + w.d.n(4);
                let kept = w.d.p(50).then_some(RemovalKept { seq: 1, excluded_at: g, term: 1, vote: None });
                w.say(node, E::RangeRemoved { range, generation: g, incarnation: 1, cause: RangeRemovedCause::Collected, kept }); }
            12 => { let (range, right) = (w.any(), w.any()); let at = w.d.n(6);
                w.say(1, E::RangeMerged { range, right, begun: 1, index: at + 1, right_index: at, right_generation: 1, right_applied: at });
                if w.d.p(70) && range != right { let r = w.r[&right].clone(); let was = w.r[&range].clone();
                    let now = R { s: was.s.min(r.s), e: was.e.max(r.e), g: was.g.max(r.g) + 1, i: was.i + 1, old: vec![(was.s, was.e, was.g, was.i)] }; w.r.insert(range, now); let s = w.stated(range, true); w.say(1, s); } }
            13 | 14 => { let range = w.any(); let i = w.r[&range].i + w.d.n(2); let effect = [ApplyEffect::Took, ApplyEffect::Aborted, ApplyEffect::Refused, ApplyEffect::Applied][w.d.n(4) as usize];
                let node = 1 + w.d.n(3); w.say(node, E::RaftApply { server: node, range, index: i, entry_term: 1, hash: 1, key: None, effect }); }
            15 => { let range = w.any(); let mut r = w.r[&range].clone(); r.old.push((r.s, r.e, r.g, r.i)); (r.s, r.e) = w.span(); r.g += 1; r.i += 1 + w.d.n(3);
                if w.d.p(wild + 10) { w.r.insert(range, r); let s = w.stated(range, true); let n = 1 + w.d.n(3); w.say(n, s); } }
            16 => { let first = if w.d.p(wild) { w.d.n(20) } else { w.ids }; let last = first + w.d.n(5); w.ids = w.ids.max(last + 1); let i = w.d.n(40);
                w.say(1, E::RangeIdsLeased { node: 1 + i % 3, run: 1 + i % 3, first, last, index: i }); }
            _ => for _ in 0..5 { w.raft(); },
        }
    }
    w.out
}
fn plain(words: &str) -> String {
    let mut out = String::new(); let mut quoted = false;
    for c in words.chars() { if c == '"' { quoted = !quoted; out.push(c); } else if !quoted { if c.is_ascii_digit() { if !out.ends_with('#') { out.push('#'); } } else { out.push(c); } } }
    out
}
#[test]
fn old_and_new_say_the_same() {
    let of: u64 = std::env::var("REVL3_RUNS").ok().and_then(|n| n.parse().ok()).unwrap_or(400_000);
    let lanes = std::thread::available_parallelism().map_or(2, |n| n.get() as u64);
    let work = |lane: u64| {
        let (mut wrong, mut records, mut late) = (0u64, 0u64, 0u64); let mut said: BTreeMap<String, BTreeMap<String, u64>> = BTreeMap::new();
        for seed in (0..of).filter(|seed| seed % lanes == lane) {
            let run = run(seed);
            let (mut old, mut new) = (old_shard::invariants::Checker::new(true), ananke_shard::invariants::Checker::new(true));
            let (mut old_raft, mut new_raft) = (old_raft::invariants::Checker::new(3), ananke_raft::invariants::Checker::new(3));
            let mut known = [false; 29]; let mut any = false;
            for (at, record) in run.iter().enumerate() {
                records += 1; old.push(record); new.push(record); let (on, event) = (record.node.map(|n| u64::from(n.get())), &record.event); old_raft.push(old_raft::invariants::Traced::new(on, event)); new_raft.push(ananke_raft::invariants::Traced::new(on, event));
                let (one, two) = (old.verdicts(), new.verdicts());
                for (place, ((fold, a), (_, b))) in one.iter().zip(&two).enumerate() {
                    assert!(a == b, "seed {seed} record {at} {fold:?}\nold {a:?}\nnew {b:?}\n{:#?}", &run[at.saturating_sub(14)..=at]);
                    if let Err(why) = a && !known[place] { known[place] = true; any = true; late += u64::from(at > 40); *said.entry(format!("{fold:?}")).or_default().entry(plain(why)).or_default() += 1; }
                }
                for (place, (a, b)) in old_raft.eight().iter().zip(new_raft.verdicts()).enumerate() {
                    assert!(*a == b, "seed {seed} record {at} raft {place}\nold {a:?}\nnew {b:?}\n{:#?}", &run[at.saturating_sub(14)..=at]);
                    if let Some(why) = a && !known[21 + place] { known[21 + place] = true; any = true; late += u64::from(at > 40); *said.entry(format!("raft {place}")).or_default().entry(plain(why)).or_default() += 1; }
                }
            }
            for ((fold, a), (_, b)) in old.ends().iter().zip(&new.ends()) { assert!(a == b, "seed {seed} at the end {fold:?}\nold {a:?}\nnew {b:?}"); }
            let owners = (format!("{:?} {:?} {}", old.owners().installed_voters(), old.owners().excused(), old.owners().crash_cut_installs()), format!("{:?} {:?} {}", new.owners().installed_voters(), new.owners().excused(), new.owners().crash_cut_installs()));
            assert!(owners.0 == owners.1, "seed {seed} owners\n{}\n{}", owners.0, owners.1);
            assert!(old.waited().map(|w| w.1) == new.waited().map(|w| w.1), "seed {seed} waited");
            wrong += u64::from(any);
        }
        (wrong, records, late, said)
    };
    let all: Vec<_> = std::thread::scope(|s| { let jobs: Vec<_> = (0..lanes).map(|lane| s.spawn(move || work(lane))).collect(); jobs.into_iter().map(|job| job.join().unwrap()).collect() });
    let mut said: BTreeMap<String, BTreeMap<String, u64>> = BTreeMap::new(); let mut sum = (0, 0, 0);
    for (wrong, records, late, some) in all { sum = (sum.0 + wrong, sum.1 + records, sum.2 + late); for (fold, words) in some { for (word, n) in words { *said.entry(fold.clone()).or_default().entry(word).or_default() += n; } } }
    println!("REVL3 {of} runs, {} wrong, {} records, {} first words after record 40, {} different sentences", sum.0, sum.1, sum.2, said.values().map(BTreeMap::len).sum::<usize>());
    for (fold, words) in &said { println!("REVL3 {fold}: {} in {} sentences", words.values().sum::<u64>(), words.len()); }
}
