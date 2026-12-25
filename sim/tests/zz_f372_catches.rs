//! Every catch of `ReseedMarkNotSynced` and what names it (issue #372). Never committed.

use ananke_raft::core::Variants;
use ananke_shard::variant::{NodeVariant, NodeVariants};
use ananke_sim::{reseed, sweep};

#[test]
fn f372_catches() {
    let seeds: u64 = std::env::var("ANANKE_SEEDS").unwrap().parse().unwrap();
    let variant = NodeVariant::ReseedMarkNotSynced;
    let lines = sweep(seeds, |seed| {
        let report = reseed::run(
            seed,
            Variants::default(),
            NodeVariants::correct().with(variant),
        );
        match report.check() {
            Ok(()) => format!("CATCH {seed} none"),
            Err(why) => format!("CATCH {seed} {}", why.chars().take(400).collect::<String>()),
        }
    });
    for line in lines {
        println!("{line}");
    }
}
