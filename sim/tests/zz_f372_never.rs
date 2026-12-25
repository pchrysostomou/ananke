//! What a range that is not back long after a loss waits for (issue #372). Never committed.

use ananke_env::TraceEvent;
use ananke_sim::shard;

/// The seed, the node and the range, from the runs that measured the time without a third replica.
const NEVER: &[(u64, u64, u64)] = &[(16, 5, 2), (16, 5, 35), (21, 4, 11), (21, 4, 2), (24, 1, 2), (24, 1, 35), (26, 3, 19), (26, 3, 2), (102, 3, 19), (102, 3, 2), (151, 3, 11), (170, 5, 2), (170, 5, 35), (243, 2, 27), (256, 4, 2), (290, 4, 11), (290, 4, 2), (348, 2, 28), (360, 4, 11), (360, 4, 2), (392, 3, 2), (392, 3, 3), (421, 2, 21), (438, 5, 2), (499, 5, 2), (520, 2, 19), (520, 2, 2), (589, 3, 11), (589, 3, 2), (601, 5, 11), (601, 5, 2), (602, 2, 30), (634, 5, 2), (651, 3, 19), (651, 3, 2), (653, 1, 2), (653, 1, 27), (663, 5, 2), (669, 2, 11), (669, 2, 2), (684, 2, 3), (690, 4, 2), (702, 2, 11), (707, 3, 30), (709, 4, 11), (709, 4, 2)];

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
