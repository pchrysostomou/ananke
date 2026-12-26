//! Temporary, never committed: how the right halves of #220 came to one replica (#406).
use ananke_env::TraceEvent;
use ananke_shard::invariants::{FirstCopies, FirstCopy};
use ananke_sim::{seeds, shard, sweep};

const NAMED: [u64; 8] = [20, 281, 620, 672, 789, 812, 937, 953];

#[test]
fn story() {
    let runs = sweep(seeds(), |seed| {
        let report = shard::run(seed);
        let records = report.records();
        let mut fold = FirstCopies::default();
        for record in records {
            fold.push(record);
        }
        fold.settle();
        let refused: Vec<(u64, ananke_env::Instant)> = records
            .iter()
            .filter_map(|record| match &record.event {
                TraceEvent::RaftRefused { server, .. } => Some((*server, record.at)),
                _ => None,
            })
            .collect();
        let splits: Vec<(u64, FirstCopy)> = fold.splits().map(|(right, one)| (*right, one.clone())).collect();
        (seed, refused, splits)
    });
    let (mut all, mut short) = (0, 0);
    for (seed, refused, splits) in runs {
        for (right, one) in splits {
            all += 1;
            short += usize::from(!one.short.is_empty());
            if !one.short.is_empty() || one.committed.is_none() {
                println!("OLD seed {seed} named {} R {right}: {one:?} refused {refused:?}", NAMED.contains(&seed));
            }
        }
    }
    println!("OLD {all} splits, {short} short");
}
