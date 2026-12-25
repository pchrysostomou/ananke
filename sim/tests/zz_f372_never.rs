//! What a range that is not back long after a loss waits for (issue #372). Never committed.

use ananke_env::TraceEvent;
use ananke_sim::shard;

/// The seed, the node and the range, from the runs that measured the time without a third replica.
const NEVER: &[(u64, u64, u64)] = &[(12, 3, 2), (12, 3, 27), (16, 5, 2), (16, 5, 35), (21, 4, 11), (21, 4, 2), (24, 1, 2), (24, 1, 35), (29, 2, 35), (58, 3, 11), (170, 5, 2), (170, 5, 35), (243, 2, 27), (248, 2, 19), (256, 4, 2), (290, 4, 11), (290, 4, 2), (298, 1, 28), (329, 1, 2), (329, 1, 3), (360, 4, 11), (360, 4, 2), (367, 2, 2), (367, 2, 35), (405, 1, 19), (405, 1, 2), (421, 2, 21), (438, 5, 2), (499, 5, 2), (537, 1, 19), (537, 1, 2), (601, 5, 11), (601, 5, 2), (634, 5, 2), (642, 3, 11), (642, 3, 2), (663, 5, 2), (690, 4, 2), (702, 3, 11), (702, 3, 2), (707, 3, 30), (709, 4, 11), (709, 4, 2), (776, 1, 2), (776, 1, 27), (787, 2, 19)];

#[test]
fn f372_never() {
    let lines = ananke_sim::sweep(NEVER.len() as u64, |at| {
        let (seed, node, range) = NEVER[usize::try_from(at).unwrap()];
        let report = shard::run(seed);
        let records = report.records();
        let lost = records
            .iter()
            .rposition(|r| matches!(r.event, TraceEvent::RaftRefused { server, .. } if server == node))
            .unwrap_or(0);
        let name = format!("range: {range}, ");
        let kept: Vec<String> = records[lost..]
            .iter()
            .map(|r| (r, format!("{:?}", r.event)))
            .filter(|(r, text)| {
                (text.contains(&name) || text.contains(&format!("range: {range} }}")))
                    && !matches!(r.event, TraceEvent::RaftApply { .. } | TraceEvent::RaftCommit { .. })
                    || text.contains("Refused { server")
                    || text.contains("Crash")
            })
            .map(|(r, text)| format!("{:?} {:?} {}", r.at, r.node, text.chars().take(330).collect::<String>()))
            .collect();
        let from = kept.len().saturating_sub(70);
        let mut out = vec![format!(
            "NEVER seed {seed} node {node} range {range}: lost at {:?}, the end at {:?}, {} records kept",
            records[lost].at,
            records.last().map(|r| r.at),
            kept.len()
        )];
        out.extend(kept[..from.min(25)].iter().map(|l| format!("NEVER {seed} {range} first {l}")));
        out.extend(kept[from..].iter().map(|l| format!("NEVER {seed} {range} last {l}")));
        out
    });
    for line in lines.iter().flatten() {
        println!("{line}");
    }
}
