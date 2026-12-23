//! Not committed: the collector's directed runs, hashed per seed, on two trees.

use ananke_env::sim::TraceRecord;
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_sim::{collection, seeds, sweep};

fn fnv(bytes: &[u8], mut hash: u64) -> u64 {
    for &byte in bytes {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    hash
}

fn line(name: &str, seed: u64, records: &[TraceRecord]) -> String {
    let mut hash = 0xcbf2_9ce4_8422_2325;
    for record in records {
        hash = fnv(format!("{record:?}").as_bytes(), hash);
    }
    let asked = records
        .iter()
        .filter(|record| {
            matches!(&record.event, ananke_env::TraceEvent::MessageSent { payload, .. }
                if payload.first() == Some(&0x52))
        })
        .count();
    format!("{name} {seed} {} {hash:016x} asks {asked}", records.len())
}

#[test]
fn zz_shapes() {
    let lines = sweep(seeds(), |seed| {
        let mut out = Vec::new();
        for shape in collection::Shape::ALL {
            for (label, variants) in [
                ("correct", RangeVariants::correct()),
                (
                    "named",
                    RangeVariants::of(&[RangeVariant::CollectionAnswersNamedAsker]),
                ),
            ] {
                let run = collection::run(seed, shape, variants);
                out.push(line(&format!("{}-{label}", shape.name()), seed, &run.records));
            }
        }
        out
    });
    for l in lines.into_iter().flatten() {
        println!("IDENTITY {l}");
    }
}
