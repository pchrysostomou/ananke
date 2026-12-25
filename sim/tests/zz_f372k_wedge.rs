//! Never committed (issue #372, MARK-f372k): seeds of the correct node where the meta bound fails
//! without D-142's exception, for a right half that the quarantine alone excuses.
use ananke_raft::core::Variants;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;
use ananke_sim::{shard, sweep};

fn search(from: u64, seeds: u64) {
    let lines = sweep(seeds, |step| {
        let seed = from + step;
        let mut out = Vec::new();
        for plain in [true, false] {
            let schedule = if plain { shard::Schedule::plain(seed) } else { shard::Schedule::draw(seed) };
            let now = shard::run_with(seed, schedule, Variants::default(), NodeVariants::correct(), RangeVariants::correct());
            let excused = now.meta_lags_excused_by_the_quarantine();
            if excused.is_empty() { continue; }
            let without = now.meta_converges_without_the_exception();
            let halves = now.right_halves();
            for lag in excused {
                out.push(format!(
                    "WEDGE {} {seed} fails-without {} lag {lag:?} check {} converges {} refusals {} reorder {} half {:?}",
                    if plain { "plain" } else { "sweep" },
                    without.is_err(),
                    now.check().is_ok(),
                    now.meta_converges().is_ok(),
                    now.refusals().len(),
                    now.schedule.faults.iter().any(|f| matches!(f, shard::Fault::MetaReorder { .. })),
                    halves.get(&lag.range),
                ));
            }
        }
        out
    });
    println!("WEDGE searched {from} to {}", from + seeds);
    for line in lines.iter().flatten() { println!("{line}"); }
}
#[test]
fn f372k_wedge_a() { search(0, 6000); }
#[test]
fn f372k_wedge_b() { search(6000, 6000); }
#[test]
fn f372k_wedge_c() { search(12000, 5000); }
