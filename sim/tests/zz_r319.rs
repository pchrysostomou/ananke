//! A reviewer's faults on the real node, never committed.
use ananke_env::TraceEvent;
use ananke_shard::invariants::folded;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::server::PLANT319;
use ananke_sim::collection::{self, Shape};
use ananke_sim::{seeds, shard, sweep};
use bytes::Bytes;
use std::sync::atomic::Ordering;

fn cut(words: &str) -> String {
    words.chars().take(210).map(|c| if c == '\t' || c == '\n' { ' ' } else { c }).collect()
}

/// A node of a finished run reads a key of another range by a descriptor that it alone states.
#[test]
fn r319_the_caller_that_leaves_the_readd_window_out() {
    for seed in 0..10 {
        let mut report = collection::run(seed, Shape::HeldSuccess, RangeVariants::correct());
        let before = report.check_beside_the_readd_window().map(|_| ());
        let checker = folded(&report.records);
        let range = report.range;
        let last = checker.descriptors().at(range, u64::MAX).expect("a value").clone();
        let node = last.voters[0];
        let of = |record: &&ananke_env::sim::TraceRecord| {
            record.node.is_some_and(|n| u64::from(n.get()) == node)
        };
        let applied = report
            .records
            .iter()
            .filter(of)
            .filter_map(|record| match record.event {
                TraceEvent::RaftApply { range: r, index, .. } if r == range => Some(index),
                _ => None,
            })
            .max()
            .expect("an apply");
        let like = report.records.iter().rev().find(of).expect("a record").clone();
        let mut push = |event| {
            let mut record = like.clone();
            record.event = event;
            report.records.push(record);
        };
        push(TraceEvent::RangeDescriptor {
            range,
            index: applied,
            applied,
            start: ananke_raft::apply::user_key(b"zzz"),
            end: ananke_raft::apply::user_key(b"zzzzz"),
            generation: last.generation + 1,
            voters: last.voters.clone(),
            state: last.state,
        });
        push(TraceEvent::RaftRead {
            server: node,
            range,
            index: applied,
            lease: false,
            key: Bytes::from_static(b"zzzz"),
            applied,
        });
        let after = report.check_beside_the_readd_window().map(|_| ());
        let whole = folded(&report.records).ended();
        println!("C319\t{seed}\tbefore {before:?}\tafter {}", cut(&format!("{after:?}")));
        println!("C319\t{seed}\tended {}", cut(&format!("{whole:?}")));
    }
}

#[test]
fn r319_plants_on_the_sharded_sweep() {
    for plant in [1u8, 2, 3, 4, 5] {
        PLANT319.store(plant, Ordering::Relaxed);
        let lines = sweep(seeds(), |seed| {
            let report = shard::run(seed);
            let check = report.check();
            let records = report.records();
            let marked = |end: &Bytes| end.windows(4).any(|w| w == b"k05!" || w == b"k12!");
            let stated = records
                .iter()
                .filter(|r| matches!(&r.event, TraceEvent::RangeDescriptor { end, index, applied, .. } if index == applied && marked(end)))
                .count();
            let at = records.last().map(|r| r.at);
            let checker = folded(records);
            let alone: Vec<String> = checker
                .verdicts()
                .into_iter()
                .filter(|(_, verdict)| verdict.is_err())
                .map(|(fold, _)| fold.check().to_string())
                .collect();
            format!(
                "P319\t{plant}\t{seed}\tstated {stated}\tn={} {at:?}\tfolds {}\t{}",
                records.len(),
                alone.join(","),
                check.err().map_or("ok".to_owned(), |why| cut(&why))
            )
        });
        for line in lines {
            println!("{line}");
        }
        println!("P319DONE\t{plant}");
    }
}
