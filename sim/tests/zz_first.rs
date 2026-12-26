//! Temporary, never committed: how many copies a right half has before its first commit (#406).
use std::collections::BTreeMap;
use std::time::Duration;

use ananke_shard::invariants::{Fed, FirstCopies, FirstCopy};
use ananke_sim::{seeds, shard, sweep};

fn spread(name: &str, mut all: Vec<Duration>) {
    all.sort_unstable();
    if all.is_empty() {
        return println!("FIRST {name}: none");
    }
    let rank = |of: usize| all[(all.len() - 1) * of / 100].as_millis();
    println!("FIRST {name}: {} of them, ms median {} p90 {} p99 {} longest {}", all.len(), rank(50), rank(90), rank(99), rank(100));
}

#[test]
fn count() {
    let runs = sweep(seeds(), |seed| {
        let report = shard::run(seed);
        let records = report.records();
        let mut fold = FirstCopies::default();
        for record in records {
            fold.push(record);
        }
        fold.settle();
        let end = records.last().map(|record| record.at);
        let splits: Vec<(u64, FirstCopy)> = fold.splits().map(|(right, one)| (*right, one.clone())).collect();
        (seed, end, splits)
    });
    let (mut all, mut few, mut never, mut one, mut unknown, mut uncommitted) = (0, 0, 0, 0, 0, 0);
    let (mut lasted, mut to_commit) = (Vec::new(), Vec::new());
    let mut fed: BTreeMap<Fed, usize> = BTreeMap::new();
    let (mut cut_by_leader, mut cut_by_follower, mut cut_splits, mut past, mut past_leads, mut fed_splits) = (0, 0, 0, 0, 0, 0);
    let mut short_of: BTreeMap<String, usize> = BTreeMap::new();
    for (seed, end, splits) in &runs {
        for (right, split) in splits {
            all += 1;
            unknown += usize::from(split.term == 0 || split.voters.is_empty());
            match split.committed {
                Some(at) => to_commit.push(at.duration_since(split.split)),
                None => uncommitted += 1,
            }
            cut_splits += usize::from(!split.cut.is_empty());
            cut_by_leader += split.cut.iter().filter(|cut| cut.1).count();
            cut_by_follower += split.cut.iter().filter(|cut| !cut.1).count();
            fed_splits += usize::from(!split.fed.is_empty());
            for (_, how) in &split.fed {
                *fed.entry(*how).or_default() += 1;
            }
            past += usize::from(!split.past.is_empty());
            past_leads += usize::from(split.past.iter().any(|past| past.1));
            if !split.short.is_empty() {
                few += 1;
                one += usize::from(split.short.iter().any(|short| short.fewest <= 1));
                let how = split.fed.iter().map(|(_, how)| format!("{how:?}")).collect::<Vec<_>>().join("+");
                *short_of.entry(if how.is_empty() { "no install over s".into() } else { how }).or_default() += 1;
                if split.short.iter().any(|short| short.until.is_none()) {
                    never += 1;
                    println!("NEVER seed {seed} r{right} of r{} s {} fed {:?} past {:?} cut {:?} lost {:?}", split.parent, split.index, split.fed, split.past, split.cut, split.lost.map(|lost| lost.1));
                }
                for short in &split.short {
                    if let (Some(until), _) | (None, Some(until)) = (short.until, *end) {
                        lasted.push(until.duration_since(short.from));
                    }
                }
            }
            if let Some((at, keys)) = split.lost {
                println!("LOST seed {seed} r{right} of r{} s {} at {at:?}, {keys} keys written, committed {:?}, fed {:?} past {:?}", split.parent, split.index, split.committed, split.fed, split.past);
            }
        }
    }
    println!("FIRST splits {all} on {} seeds; unknown {unknown}; no first commit {uncommitted}", runs.len());
    println!("FIRST too few at some moment {few}, one or none {one}, never ends {never}; by {short_of:?}");
    println!("FIRST a voter with s given P from after it: {fed_splits} splits, {fed:?}");
    println!("FIRST cut past s first: {cut_splits} splits, by the leader {cut_by_leader}, by a follower {cut_by_follower}");
    println!("FIRST a voter without s taken past it before the first commit: {past} splits, and one of them led P then: {past_leads}");
    spread("too few for", lasted);
    spread("split to first commit", to_commit);
}
