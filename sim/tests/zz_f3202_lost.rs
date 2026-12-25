//! Temporary, never committed: what makes the lost voter's leader count node 5 able, and what ends it.
use std::collections::HashMap;

use ananke_env::TraceEvent;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;
use ananke_sim::ranges::placeholder::{self, READ};

#[test]
fn lost() {
    for seed in 0..20 {
        let run = placeholder::lost_voter(seed, NodeVariants::correct(), RangeVariants::correct())
            .expect("the voter is lost");
        let able = |want: bool, from: usize| {
            (from..run.records.len()).find(|&i| {
                matches!(run.records[i].event, TraceEvent::RaftReadsConfirmable { server: 4, range: READ, confirmable, .. } if confirmable == want)
            })
        };
        let told = able(false, 0).expect("the leader is told");
        let Some(from) = able(true, told) else {
            println!("LOST {seed} never able again");
            continue;
        };
        let to = able(false, from).expect("it ends");
        let mut text: HashMap<String, String> = HashMap::new();
        for record in &run.records[..=to] {
            if let TraceEvent::MessageSent { id, payload, .. } = &record.event
                && let Ok(decoded) = ananke_shard::frame::decode(payload)
            {
                let one = |tagged: &ananke_shard::frame::Tagged| {
                    let body = format!("{:?}", tagged.frame.message);
                    let body: String = body.chars().take(260).collect();
                    (tagged.range.get() == READ).then(|| format!("from {:?}: {body}", tagged.frame.from))
                };
                let said: Vec<String> = decoded.messages.iter().filter_map(one).collect();
                text.insert(format!("{id:?}"), said.join(" | "));
            }
        }
        let since = run.records[from].at;
        println!("LOST {seed} able for {:?}", run.records[to].at.duration_since(since));
        if seed > 1 {
            continue;
        }
        for (i, record) in run.records.iter().enumerate().take(to + 1).skip(from.saturating_sub(12)) {
            let said = match &record.event {
                TraceEvent::MessageDelivered { id, .. } => match text.get(&format!("{id:?}")) {
                    Some(said) if !said.is_empty() => format!("DELIVERED {said}"),
                    _ => continue,
                },
                TraceEvent::MessageSent { .. } => continue,
                other => {
                    let text = format!("{other:?}");
                    if !text.starts_with("Raft") || !text.contains(&format!("range: {READ}")) {
                        continue;
                    }
                    text.chars().take(240).collect()
                }
            };
            println!("LOST {seed} {i} {:?} node {:?} {said}", record.at, record.node);
        }
    }
}
