//! Probe, never committed: what the window of shape (iii) holds, and what the variant leaves.
use std::collections::BTreeMap;
use ananke_env::TraceEvent;
use ananke_shard::invariants::{self, Fold};
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_sim::split::PARENT;
use ananke_sim::split::crash::crash_splitting;
use ananke_sim::{seeds, sweep};

fn kind(event: &TraceEvent) -> String {
    let said = format!("{event:?}");
    let name: String = said.chars().take_while(char::is_ascii_alphanumeric).collect();
    name
}

#[test]
fn probe() {
    let n = seeds();
    for (name, variants) in [
        ("correct", RangeVariants::correct()),
        ("variant", RangeVariants::of(&[RangeVariant::SplitNotAtomicWithDescriptor])),
    ] {
        let lines = sweep(n, |seed| {
            let run = match std::panic::catch_unwind(|| crash_splitting(seed, variants)) {
                Ok(run) => run,
                Err(why) => {
                    let why = why.downcast_ref::<String>().cloned().unwrap_or_else(|| "?".into());
                    return (vec![format!("PANIC {}", why.chars().filter(|c| !c.is_ascii_digit()).take(200).collect::<String>().replace('\n', " "))], seed);
                }
            };
            let mut keys = Vec::new();
            let on4 = |r: &ananke_env::sim::TraceRecord| r.node.map(|n| n.get()) == Some(4);
            let crash = run.records.iter().position(|r| matches!(r.event, TraceEvent::NodeCrashed { .. })).unwrap();
            let commit = run.records[..crash].iter().rposition(|r| matches!(r.event, TraceEvent::RaftCommit { server: 4, range: PARENT, .. })).unwrap();
            for r in run.records[commit + 1..crash].iter().filter(|r| on4(r)) {
                let k = kind(&r.event);
                if !k.starts_with("Message") { keys.push(format!("in-window {k}")); }
            }
            let short = |s: String| s.split_once(": ").map_or(s.clone(), |(_, b)| b.chars().take(140).collect());
            match run.window() {
                Ok(w) => {
                    keys.push(format!("again {}", w.again));
                    keys.push(format!("waited-ms {}", w.waited.as_micros() / 1000));
                    keys.push(format!("lived-50us {}", w.lived.as_micros() / 50));
                    match run.back_at(&w) {
                        Ok(at) => {
                            let folds = invariants::folded_for_moves(&run.records[..=at]);
                            keys.push(format!("at-start 7:{} 8:{}", folds.verdict_of(Fold::DescriptorAgreement).is_err(), folds.verdict_of(Fold::RightHalf).is_err()));
                        }
                        Err(why) => keys.push(format!("back {}", short(why))),
                    }
                }
                Err(why) => keys.push(format!("window {}", short(why))),
            }
            keys.push(format!("recovered {:?}", run.recovered().map_err(short)));
            keys.push(format!("lost {:?}", run.lost().map_err(short)));
            keys.push(format!("serve {:?}", run.both_halves_serve().map_err(short)));
            keys.push(format!("check {:?}", run.check().map_err(short)));
            let took = run.took_the_stale_write();
            keys.push(format!("took {:?}", took));
            let folds = invariants::folded_for_moves(&run.records);
            for (fold, said) in folds.verdicts() { if said.is_err() { keys.push(format!("fold {fold:?}")); } }
            keys.push(format!("lin {:?}", ananke_sim::lin::check(&run.history()).map_err(|v| format!("{:?}", v.key))));
            keys.push(format!("whole {}/{}", run.recovered().map_or("?".into(), |r| format!("{r:?}")), run.lost().map_or("?".into(), |l| l.to_string())));
            keys.sort(); 
            (keys, seed)
        });
        let mut counts: BTreeMap<String, (usize, Vec<u64>)> = BTreeMap::new();
        for (mut keys, seed) in lines {
            keys.dedup();
            for k in keys { let e = counts.entry(k).or_default(); e.0 += 1; if e.1.len() < 4 { e.1.push(seed); } }
        }
        for (k, (c, at)) in counts { println!("PROBE {name} {c:5} {k} {at:?}"); }
    }
}
