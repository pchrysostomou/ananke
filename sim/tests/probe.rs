//! A reviewer's probes of D-211, never committed.

use std::collections::BTreeMap;

use ananke_env::TraceEvent;
use ananke_shard::range_variant::RangeVariants;
use ananke_sim::collection::{self, Back, Shape};
use ananke_sim::ranges::held;
use ananke_sim::{seeds, sweep};

/// Every start of the asker, and what it says: whether it holds the range, and its marks.
fn starts(report: &collection::Report) -> Vec<(bool, Vec<(u64, u64)>)> {
    report
        .records
        .iter()
        .filter(|record| record.node.map(|node| u64::from(node.get())) == Some(report.asker))
        .filter_map(|record| match &record.event {
            TraceEvent::RangesRestated {
                ranges, departed, ..
            } => Some((ranges.contains(&report.range), departed.clone())),
            _ => None,
        })
        .collect()
}

#[test]
fn probe_again() {
    let runs = sweep(seeds(), |seed| {
        let shape = Shape::Back(Back::Again);
        let report = collection::run(seed, shape, RangeVariants::correct());
        report.built().map_err(|why| (false, why))?;
        report.check().map_err(|why| (true, why))?;
        let of = report.range;
        let wanted = vec![
            (true, vec![]),
            (true, vec![(of, 2)]),
            (false, vec![(of, 4)]),
            (false, vec![(of, 4)]),
            (true, vec![(of, 4)]),
        ];
        let found = starts(&report);
        if found != wanted {
            return Err((true, format!("seed {seed}: the starts say {found:?}")));
        }
        let lost = report.at(collection::Mark::Healed);
        let states: Vec<String> = report.records[lost..]
            .iter()
            .filter(|record| record.node.map(|node| u64::from(node.get())) == Some(report.asker))
            .filter_map(|record| match &record.event {
                TraceEvent::RangeCreated { range, .. } if *range == of => {
                    Some("created".to_owned())
                }
                TraceEvent::RaftRecovered { range, state, .. } if *range == of => {
                    Some(state.as_str().to_owned())
                }
                _ => None,
            })
            .collect();
        if states != ["created", "quarantined", "quarantined"] {
            return Err((true, format!("seed {seed}: not quarantined: {states:?}")));
        }
        Ok(())
    });
    let mut told = BTreeMap::new();
    let mut wrong = 0;
    for run in &runs {
        match run {
            Ok(()) => *told.entry("passed".to_owned()).or_insert(0) += 1,
            Err((failed, why)) => {
                wrong += u64::from(*failed);
                println!("PROBE again {why}");
                *told.entry(format!("failed {failed}")).or_insert(0) += 1;
            }
        }
    }
    println!("PROBE again: {told:?}");
    assert_eq!(wrong, 0);
    assert!(
        told.get("passed")
            .is_some_and(|passed| passed * 2 > runs.len())
    );
}

#[test]
fn probe_left_first() {
    let runs = sweep(seeds(), |seed| {
        let run = held::left_first(seed, RangeVariants::correct()).map_err(|why| (false, why))?;
        run.check(seed).map_err(|why| (true, why))
    });
    let mut told = BTreeMap::new();
    let (mut wrong, mut passed) = (0, 0);
    for run in &runs {
        match run {
            Ok(what) => {
                if passed == 0 {
                    println!("PROBE left first, one that passed: {what}");
                }
                passed += 1;
            }
            Err((failed, why)) => {
                wrong += u64::from(*failed);
                println!("PROBE left first {why}");
                *told.entry(format!("failed {failed}")).or_insert(0) += 1;
            }
        }
    }
    println!("PROBE left first: {passed} passed, {told:?}");
    assert_eq!(wrong, 0);
    assert!(passed * 2 > runs.len());
}
