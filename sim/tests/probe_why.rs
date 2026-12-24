//! A probe, never merged: which walks fail once a record, or a line of check 13, is gone.
#![allow(clippy::all)]
use ananke_raft::invariants::OFF;
use ananke_sim::returning::{self, Counted, Ended, Rules};
use ananke_sim::sweep;

fn kind(name: &str, share: u64, off: u64, rules: Rules, walk: fn(u64, Rules) -> Ended) {
    OFF.store(off, std::sync::atomic::Ordering::Relaxed);
    let ended = sweep(1_000, |seed| {
        let first = (share * 1_000 + seed) * 10;
        (first..first + 10).map(|at| (at, walk(at, rules))).collect::<Vec<_>>()
    });
    let ended: Vec<(u64, Ended)> = ended.into_iter().flatten().collect();
    let mut counted = Counted::default();
    ended.iter().for_each(|walk| counted.add(walk.1.counted));
    let begins = |walk: &Ended, with: &str| walk.broken.as_deref().is_some_and(|why| why.starts_with(with));
    let of = |what: &str, is: &dyn Fn(&Ended) -> bool| {
        let those: Vec<u64> = ended.iter().filter(|w| is(&w.1)).map(|w| w.0).collect();
        println!("P9 {name}, share {share}: {} walks {what}: {:?}", those.len(), &those[..those.len().min(12)]);
    };
    println!("P9 {name}, share {share}: {}; 0 walks where one had gone on; stood still {}", counted.judged, counted.stood_still);
    of("fail check 13", &|w| begins(w, "incoming voters"));
    of("fail another check of Raft's", &|w| w.broken.is_some() && !begins(w, "incoming voters"));
    of("fail check 23", &|w| w.returned_wrongly.is_some());
    of("do not come back", &|w| w.stuck.is_some());
    if let Some((at, walk)) = ended.iter().find(|w| w.1.broken.is_some() || w.1.returned_wrongly.is_some()) {
        println!("P9 {name}, walk {at}: {:?} {:?}", walk.broken, walk.returned_wrongly);
    }
}

fn share(share: u64) {
    let before = Rules { noop: false, ..Rules::CORRECT };
    for (what, walk) in [("plain", returning::walk as fn(u64, Rules) -> Ended), ("still", returning::walk_with_leaders_that_stand_still)] {
        for (name, off) in [("nothing off", 0), ("no crash", 1), ("no start", 2), ("no crash and no start", 3), ("no term of a new replica", 4), ("no term under an install", 8), ("none of the records", 15), ("a store's end leaves nothing", 16)] {
            kind(&format!("{what}: {name}"), share, off, Rules::CORRECT, walk);
        }
        kind(&format!("{what}: an acceptance forgets nothing, before the no-op"), share, 32, before, walk);
    }
}

macro_rules! shares { ($($name:ident $at:literal,)*) => { $(#[test] fn $name() { share($at); })* } }
shares! {
    share_0 0,
    share_1 1,
    share_2 2,
    share_3 3,
    share_4 4,
    share_5 5,
    share_6 6,
    share_7 7,
    share_8 8,
    share_9 9,
}
