//! Temporary, never committed: what a red seed of the sharded sweep did around the time its check names.
use ananke_sim::shard;

/// The seeds, each with a node, a range (0 for every range) and the time to read, in ms.
const READ: &[(u64, u64, u64, f64, f64)] = &[(8148, 2, 35, 5_900.0, 7_300.0), (8948, 2, 27, 9_800.0, 11_000.0)];

#[test]
fn stories() {
    for &(seed, node, range, from, until) in READ {
        let report = shard::run(seed);
        println!("\nN seed {seed} check {:?}", report.check().err().map(|why| why.chars().take(300).collect::<String>()));
        let of_range = format!("range: {range},");
        let mut told = 0;
        for record in report.records() {
            let ms = |at: ananke_env::Instant| at.as_nanos() as f64 / 1e6;
            if record.node.map(|node| u64::from(node.get())) != Some(node) || !(from..=until).contains(&ms(record.at)) { continue; }
            let line = format!("{:?}", record.event);
            let of_note = ["RaftTerm", "RaftVote", "RangeCreated", "RangePromised", "RangeReplicaCreated", "RaftRecovered", "RaftSnapshot", "RaftReseeded", "RangeRemoved"];
            let of_node = ["RangesRestated", "RaftRefused", "NodeCrashed", "NodeRestarted"];
            let told_of = (range == 0 || line.contains(&of_range)) && of_note.iter().any(|name| line.starts_with(name));
            if (told_of || of_node.iter().any(|name| line.starts_with(name))) && told < 120 {
                told += 1;
                println!("N {:.3} (decided {:.3}) {}", ms(record.at), ms(record.decided), &line[..line.len().min(200)]);
            }
        }
    }
}
