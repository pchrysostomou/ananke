//! The third review of #319: what the checks cost on the longest runs of the sweeps.
#![allow(missing_docs, clippy::all, unused)]
use ananke_env::sim::TraceRecord;
use ananke_raft::core::Variants;
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_shard::variant::NodeVariants;
use ananke_shard::{invariants as new, invariants_old as main_form};
use ananke_sim::{raft, shard};

#[test]
fn rev319c_cost() {
    let nodes = NodeVariants::correct;
    let runs: Vec<(&str, Box<dyn Fn(u64) -> Vec<TraceRecord>>)> = vec![
        ("sharded", Box::new(|s| shard::run(s).records().to_vec())),
        ("sharded, IdBlockResumed to the end", Box::new(move |s| shard::run_to_the_end(s, Variants::default(), nodes(), RangeVariants::of(&[RangeVariant::IdBlockResumed])).records().to_vec())),
        ("node", Box::new(move |s| raft::run_on_the_node(s, Variants::default(), nodes(), RangeVariants::correct()).records)),
    ];
    for (name, run) in &runs {
        let longest = (0..12).map(|s| (s, run(s))).max_by_key(|(_, t)| t.len()).unwrap();
        let (seed, t) = longest;
        let ms = |f: &dyn Fn() -> bool| (0..7).map(|_| { let c = std::time::Instant::now(); let ok = f(); (c.elapsed().as_secs_f64() * 1e3, ok) }).min_by(|a, b| a.0.total_cmp(&b.0)).unwrap();
        let folded = new::folded_for_moves(&t);
        println!("{name}: seed {seed}, {} records, waited {:?}; main {:?} ms, new {:?} ms", t.len(), folded.waited().map(|(_, n)| n),
            ms(&|| main_form::all_for_moves(&t).is_ok()), ms(&|| new::all_for_moves(&t).is_ok()));
        // The same records eight times over, each time by ranges of its own: a run eight times as long would be.
    }
}
