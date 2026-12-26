//! Temporary, never committed: what the meta bound's exception excuses with and without the rule, and #372's ranges.
use ananke_raft::core::Variants;
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_shard::variant::NodeVariants;
use ananke_sim::shard::{self, Report, Schedule};
use ananke_sim::{seeds, sweep};

fn on_and_off() -> [(&'static str, RangeVariants); 2] {
    [("on", RangeVariants::correct()), ("off", RangeVariants::from(RangeVariant::PlaceholderNeverVotes))]
}

fn moved(seed: u64, of: RangeVariants) -> Report {
    shard::run_with(seed, Schedule::draw(seed), Variants::default(), NodeVariants::correct(), of)
}

fn table(what: &str, of: RangeVariants) {
    let found = sweep(seeds(), |seed| {
        let report = moved(seed, of.clone());
        let halves = report.right_halves();
        let excused: Vec<u64> = halves.iter().filter(|(_, half)| half.excused()).map(|(range, _)| *range).collect();
        let still: Vec<u64> = halves.iter().filter(|(_, half)| half.still_excused()).map(|(range, _)| *range).collect();
        let nobody: Vec<u64> = report.ranges_nobody_can_lead().into_keys().collect();
        let lags = report.meta_lags_excused().len();
        let told: Vec<String> = nobody.iter().map(|range| format!("seed {seed} range {range}: {:?}", halves.get(range))).collect();
        (seed, excused, still, nobody, lags, report.meta_converges().err(), told)
    });
    let sum = |of: &dyn Fn(&(u64, Vec<u64>, Vec<u64>, Vec<u64>, usize, Option<String>, Vec<String>)) -> usize| found.iter().map(of).sum::<usize>();
    println!("\nE {what}: {} seeds; halves the rulings excuse {}, still excused {}; lags excused {}; nobody can lead {} on {} seeds; meta bound red on {}",
        found.len(), sum(&|one| one.1.len()), sum(&|one| one.2.len()), sum(&|one| one.4), sum(&|one| one.3.len()),
        found.iter().filter(|one| !one.3.is_empty()).count(), found.iter().filter(|one| one.5.is_some()).count());
    for one in found.iter().filter(|one| one.5.is_some()).take(4) { println!("E {what}: red seed {} {:?}", one.0, one.5); }
    for line in found.iter().flat_map(|one| &one.6).take(24) { println!("E {what}: {}", &line[..line.len().min(420)]); }
}

#[test]
fn a_on() { table("on", RangeVariants::correct()); }

#[test]
fn b_off() { table("off", RangeVariants::from(RangeVariant::PlaceholderNeverVotes)); }

#[test]
fn c_probe() {
    for (seed, ranges) in [(243, &[27, 28][..]), (421, &[21]), (1052, &[35]), (1070, &[28])] {
        for (what, of) in on_and_off() {
            for (moves, report) in [("still", shard::run_without_moves(seed, Variants::default(), NodeVariants::correct(), of.clone())), ("moved", moved(seed, of.clone()))] {
                let (halves, nobody) = (report.right_halves(), report.ranges_nobody_can_lead());
                for range in ranges {
                    println!("\nP {seed} r{range} rule {what} {moves}: nobody can lead {}; half {}", nobody.contains_key(range),
                        halves.get(range).map_or("none".into(), |half| format!("{half:?}")));
                }
            }
        }
    }
}
