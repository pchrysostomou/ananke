//! Never committed: the membership scenario on the node over 10,000 seeds (D-222).
use ananke_raft::core::Variants;
use ananke_sim::raft::Cluster;
use ananke_sim::{membership, sweep};

fn members(from: u64, count: u64) {
    let rows = sweep(count, |step| {
        let seed = from + step;
        let report = membership::run_on(Cluster::Node, seed, Variants::correct());
        let unheard: Vec<u64> = report
            .ranges()
            .into_iter()
            .filter(|&range| {
                report.uniform()
                    && report.write_asked_after_heal_of(range)
                    && report.time_to_write_after_heal_of(range).is_none()
                    && !report.write_heard_after_heal_of(range)
            })
            .collect();
        (seed, report.uniform(), report.check().err(), unheard)
    });
    for (seed, _, verdict, unheard) in &rows {
        if let Some(why) = verdict {
            println!("FAILS|{seed}|{why:.300}");
        }
        if !unheard.is_empty() {
            println!("UNHEARD|{seed}|{unheard:?}");
        }
    }
    let failed = rows.iter().filter(|r| r.2.is_some()).count();
    println!(
        "DONE|{from}|{} runs, {} uniform, {failed} fail",
        rows.len(),
        rows.iter().filter(|r| r.1).count()
    );
    assert_eq!(failed, 0);
}

#[test]
fn d222_members_0() {
    members(0, 2_500);
}

#[test]
fn d222_members_1() {
    members(2_500, 2_500);
}

#[test]
fn d222_members_2() {
    members(5_000, 2_500);
}

#[test]
fn d222_members_3() {
    members(7_500, 2_500);
}
