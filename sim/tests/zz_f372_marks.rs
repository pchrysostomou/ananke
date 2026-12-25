//! Never committed (issue #372): how the ranges of the victim are restated where the refused mark
//! was written unsynced, and what names the catch.
use ananke_env::TraceEvent;
use ananke_raft::core::Variants;
use ananke_shard::variant::{NodeVariant, NodeVariants};
use ananke_sim::reseed;
use ananke_sim::sweep;

#[test]
fn f372_marks() {
    let lines = sweep(100, |seed| {
        let report = reseed::run(seed, Variants::default(), NodeVariants::correct().with(NodeVariant::ReseedMarkNotSynced));
        let why = report.check().err();
        let (mut said, mut since) = (Vec::new(), 0);
        for x in &report.records {
            match &x.event {
                TraceEvent::NodeCrashed { node } if node.get() == 3 => said.push("X".to_owned()),
                TraceEvent::NodeRestarted { node } if node.get() == 3 => { since += 1; said.push("up".to_owned()); }
                TraceEvent::RaftRefused { server: 3, reason } => said.push(format!("REFUSED[{}]", reason.chars().take(46).collect::<String>())),
                TraceEvent::RaftRecovered { server: 3, range, state, .. } if since > 0 => said.push(format!("{range}:{state:?}")),
                _ => {}
            }
        }
        let clause = why.as_deref().map_or("none".to_owned(), |w| w.chars().skip_while(|c| *c != '(').take(24).collect());
        format!("MARK {seed} {clause} | {}", said.join(" "))
    });
    for line in lines {
        println!("{line}");
    }
}
