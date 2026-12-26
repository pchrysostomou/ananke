//! Temporary, never committed: seed 83 under the variant that forgets a promise at the split's
//! apply, from the first word of R to the second leader of one term.
use ananke_env::TraceEvent;
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_sim::split::placeholder::{Between, run_two_candidates};

#[test]
fn story() {
    let forgets = RangeVariants::of(&[RangeVariant::ReplicaForgetsPromise]);
    for (seed, variants) in [(83_u64, forgets), (83, RangeVariants::correct()), (137, forgets)] {
        let run = run_two_candidates(seed, variants, Between::TheSplit);
        let start = run.records[run.from].at;
        println!(
            "T seed {seed}: x {} stays {} second {} right {} crash at {start:?}, leaders since {:?}, votes of x {:?}, checks {:?}",
            run.x, run.stays, run.crashed, run.right, run.leaders(), run.votes_of_x(), run.check()
        );
        let range = format!("range: {},", run.right);
        let mut lines = 0;
        let mut led = 0;
        for (at, record) in run.records.iter().enumerate() {
            let whole = format!("{:?}", record.event);
            let of = whole.contains(&range) || whole.contains(&format!("range: {} }}", run.right))
                || whole.starts_with("RangeSplit") || whole.starts_with("NodeCrashed") || whole.starts_with("NodeStarted");
            let kind = ["RaftLeader", "RaftVote", "RangePromised", "RangeCreated", "RangeSplit", "RangeReplicaCreated",
                "NodeCrashed", "NodeStarted", "RaftTerm", "RaftQuorumLost", "RaftRole"].iter().any(|kind| whole.starts_with(kind));
            if !of || !kind || lines > 45 {
                continue;
            }
            lines += 1;
            println!("T {} {:?} n{} {}", if at < run.from { "before" } else { "since " }, record.at,
                record.node.map_or(0, |at| u64::from(at.get())), &whole[..whole.len().min(150)]);
            if matches!(record.event, TraceEvent::RaftLeader { range, .. } if range == run.right) {
                led += 1;
                if led == 2 {
                    break;
                }
            }
        }
    }
}
