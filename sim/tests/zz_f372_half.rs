//! Never committed (issue #372): what the candidates for seed 1137's pin have.
use ananke_env::{RangeCause, RecoveredAs, TraceEvent};
use ananke_raft::core::Variants;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;
use ananke_sim::shard;
use ananke_sim::sweep;

#[test]
fn f372_half() {
    let seeds = [(1252, false), (1261, false), (1472, false), (3188, false), (3568, false), (285, true), (1896, true), (3188, true)];
    let lines = sweep(seeds.len() as u64, |i| {
        let (seed, plain) = seeds[usize::try_from(i).unwrap()];
        let schedule = if plain { shard::Schedule::plain(seed) } else { shard::Schedule::draw(seed) };
        let r = shard::run_with(seed, schedule, Variants::default(), NodeVariants::correct(), RangeVariants::correct());
        let halves = r.right_halves();
        let mut out = Vec::new();
        for lag in r.meta_lags_excused_by_the_quarantine() {
            let g = lag.range;
            let half = &halves[&g];
            let x = half.quarantined.iter().next().copied().unwrap_or(0);
            let records = r.records();
            let count = |seen: &dyn Fn(&TraceEvent) -> bool| records.iter().filter(|x| seen(&x.event)).count();
            let mut roles = std::collections::BTreeMap::new();
            for rec in records { if let TraceEvent::RaftTerm { server, range, role, .. } = &rec.event { if *range == g { roles.insert(*server, format!("{role}")); } } }
            let made: Vec<String> = records.iter().filter(|r| r.node.map(|n| u64::from(n.get())) == Some(x)).filter_map(|r| match &r.event { TraceEvent::RangeCreated { range, cause, .. } if *range == g => Some(format!("{}", if *cause == RangeCause::Split { "split" } else { "other" })), _ => None }).collect();
            out.push(format!("HALF {} {seed} range {g} x {x} made {made:?} leaders {} votes-by-x {} neither {} refusals {} roles {roles:?} fixed220 {} reorder {} | {half:?} | {}",
                if plain { "plain" } else { "sweep" }, count(&|e| matches!(e, TraceEvent::RaftLeader { range, .. } if *range == g)),
                count(&|e| matches!(e, TraceEvent::RaftVote { server, range, granted: true, .. } if *range == g && *server == x)),
                count(&|e| matches!(e, TraceEvent::RaftRecovered { server, range, state: RecoveredAs::Neither, .. } if *range == g && *server == x)),
                r.refusals().len(), half.a_majority_were_220_fixed(), r.schedule.faults.iter().any(|f| matches!(f, shard::Fault::MetaReorder { .. })),
                r.meta_converges_without_the_exception().err().unwrap_or_default().chars().take(160).collect::<String>()));
        }
        out
    });
    for line in lines.iter().flatten() { println!("{line}"); }
}
