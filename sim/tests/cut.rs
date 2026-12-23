//! Temporary, never committed: what cut the second record of five removals.
use ananke_env::TraceEvent;
use ananke_shard::range_variant::RangeVariants;
use ananke_sim::collection::{self, Abandoned, Shape};

#[test]
fn cut() {
    for seed in [126, 412, 874, 952, 973] {
        let shape = Shape::Abandoned(Abandoned::JointSurvives);
        let records = collection::run(seed, shape, RangeVariants::correct()).records;
        let last = records.last().expect("some").at;
        let first = records.iter().position(|r| {
            matches!(&r.event, TraceEvent::FsyncLost { path } if path.to_string_lossy().starts_with("at the switch: "))
        });
        let first = first.expect("a removal");
        let crashes = records[first..].iter().filter(|r| matches!(r.event, TraceEvent::NodeCrashed { .. })).count();
        println!(
            "CUT seed {seed}: the run ends {:?} after the switch, crashes after it {crashes}, records after it {}",
            last.duration_since(records[first].at),
            records.len() - first - 1
        );
    }
}
