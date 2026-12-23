//! Temporary, never committed: how often a range's jobs and its install waited for each other on
//! seeds past the premerge's, a thousand in each test.
use ananke_env::TraceEvent;
use ananke_env::sim::TraceRecord;
use ananke_raft::core::Variants;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;
use ananke_sim::switch::SwitchWaits;
use ananke_sim::{raft, shard, sweep};

fn thousand(family: &str, thousand: u64, run: impl Fn(u64) -> (Vec<TraceRecord>, Option<String>) + Sync + Send) {
    let found = sweep(1000, |seed| {
        let seed = seed + 1000 * thousand;
        let (records, wrong) = run(seed);
        let waits = SwitchWaits::of(&records);
        for record in &records {
            if let TraceEvent::RaftSwitchWaited { server, range, install } = record.event {
                println!(
                    "WAIT {family} {seed} server {server} range {range} {} {:?} {:?}",
                    if install { "install" } else { "job" },
                    record.decided,
                    record.at.duration_since(record.decided)
                );
            }
        }
        if let Some(wrong) = &wrong {
            println!("FAILED {family} {seed}: {}", wrong.chars().take(1500).collect::<String>());
        }
        (waits, wrong.is_some())
    });
    let mut waits = SwitchWaits::default();
    let mut failed = 0;
    for (one, wrong) in found {
        waits.add(one);
        failed += usize::from(wrong);
    }
    println!("WAITS {family} {thousand}: {waits}; {failed} seeds failed");
    println!("SUM {family} {thousand}: {waits:?}");
}

fn shard_of(k: u64) {
    thousand("shard", k, |seed| {
        let report = shard::run(seed);
        let wrong = report.check().err().map(|e| format!("{e:?}"));
        (report.records().to_vec(), wrong)
    });
}

fn node_of(k: u64) {
    thousand("node", k, |seed| {
        let report = raft::run_on_the_node(
            seed,
            Variants::default(),
            NodeVariants::correct(),
            RangeVariants::correct(),
        );
        let wrong = report.check().err().map(|e| format!("{e:?}"));
        (report.records, wrong)
    });
}

macro_rules! thousands {
    ($($name:ident $of:ident $k:literal;)*) => {$(
        #[test]
        fn $name() {
            $of($k);
        }
    )*};
}

thousands! {
    shard_1 shard_of 1; shard_2 shard_of 2; shard_3 shard_of 3; shard_4 shard_of 4; shard_5 shard_of 5;
    shard_6 shard_of 6; shard_7 shard_of 7; shard_8 shard_of 8; shard_9 shard_of 9;
    node_1 node_of 1; node_2 node_of 2; node_3 node_of 3; node_4 node_of 4; node_5 node_of 5;
    node_6 node_of 6; node_7 node_of 7; node_8 node_of 8; node_9 node_of 9;
}
