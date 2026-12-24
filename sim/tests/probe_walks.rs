//! A probe, never merged: the walks of sim/returning.rs by shares of 1,000 seeds, ten walks each.
#![allow(clippy::all)]
use ananke_sim::returning::{self, Counted, Ended, Rules};
use ananke_sim::sweep;

fn kind(name: &str, share: u64, rules: Rules, older: u64, walk: fn(u64, Rules) -> Ended, tell: bool) {
    returning::OLDER.store(older, std::sync::atomic::Ordering::Relaxed);
    let began = std::time::Instant::now();
    let ended = sweep(1_000, |seed| {
        let first = (share * 1_000 + seed) * 10;
        (first..first + 10).map(|at| (at, walk(at, rules))).collect::<Vec<_>>()
    });
    let ended: Vec<(u64, Ended)> = ended.into_iter().flatten().collect();
    let mut counted = Counted::default();
    let mut digest = 0xcbf2_9ce4_8422_2325_u64;
    for (_, walk) in &ended {
        counted.add(walk.counted);
        digest = (digest ^ walk.digest).wrapping_mul(0x0000_0100_0000_01b3).rotate_left(17);
    }
    println!("P9 DIGEST {name}, share {share}: {} walks {digest:016x}", ended.len());
    println!("P9 {name}, share {share}: {:?} on this machine, {} records, {counted:?}", began.elapsed(), ended.iter().map(|w| w.1.records).sum::<usize>());
    println!("P9 {name}, share {share}: {}; {} walks where one had gone on; stood still {}", counted.judged, ended.iter().filter(|w| w.1.counted.judged.gone_on > 0).count(), counted.stood_still);
    let of = |what: &str, is: &dyn Fn(&Ended) -> bool| {
        let those: Vec<u64> = ended.iter().filter(|w| is(&w.1)).map(|w| w.0).collect();
        println!("P9 {name}, share {share}: {} walks {what}: {:?}", those.len(), &those[..those.len().min(12)]);
    };
    let begins = |walk: &Ended, with: &str| walk.broken.as_deref().is_some_and(|why| why.starts_with(with));
    of("fail check 13", &|w| begins(w, "incoming voters"));
    of("fail another check of Raft's", &|w| w.broken.is_some() && !begins(w, "incoming voters"));
    of("fail check 23", &|w| w.returned_wrongly.is_some());
    of("do not come back", &|w| w.stuck.is_some());
    let mut told = 0;
    for (at, walk) in &ended {
        if (walk.broken.is_some() || walk.returned_wrongly.is_some() || walk.stuck.is_some()) && told < if tell { 40 } else if name.contains("checkpoint") { 0 } else { 1 } {
            told += 1;
            println!("P9 {name}, walk {at}: {:?} {:?}\n    {}", walk.returned_wrongly, walk.stuck, walk.broken.as_deref().unwrap_or_default());
        }
    }
}

fn share(share: u64) {
    kind("correct", share, Rules::CORRECT, 0, returning::walk, true);
    kind("any checkpoint", share, Rules { generation: false, ..Rules::CORRECT }, 0, returning::walk, false);
    kind("correct, standing still", share, Rules::CORRECT, 0, returning::walk_with_leaders_that_stand_still, true);
    let before = Rules { noop: false, ..Rules::CORRECT };
    kind("before the no-op", share, before, 0, returning::walk, false);
    kind("before the no-op, standing still", share, before, 0, returning::walk_with_leaders_that_stand_still, false);
    kind("counts at once", share, Rules::CORRECT, 1, returning::walk, false);
    kind("counts at once, standing still", share, Rules::CORRECT, 1, returning::walk_with_leaders_that_stand_still, false);
    kind("both", share, before, 1, returning::walk, false);
    kind("both, standing still", share, before, 1, returning::walk_with_leaders_that_stand_still, false);
    if share == 0 { kind("joint at once", share, Rules::CORRECT, 2, returning::walk, false); }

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
