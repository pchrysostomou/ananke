//! A store that was built after a loss and was told that it votes again, on a node that starts from its disk.
// D-316

use super::*;

/// Marks the node's store of L as one that was built after a loss. Where it was `told` that it votes again, it keeps
/// that word with the index 1.
async fn rebuilt(env: SimEnv, told: bool) {
    let config = EngineConfig::new(PathBuf::from("/n1"));
    let opened = RaftStore::open_dir(env, config, KeyPrefix::group(L.get())).await;
    let (mut store, _) = opened.expect("L's store opens");
    store.mark_reseeded(9, true).await.expect("the mark");
    let word = Persist {
        term: store.term(),
        vote: store.vote(),
        truncate_from: None,
        append: Vec::new(),
        config: None,
        compact_to: None,
        settled: told,
        votes_again: told.then_some(1),
    };
    store.persist(&word).await.expect("the word");
}

/// Node 1 starts on such a store beside node 2, and node 3 stays down. So L has a leader again only if node 1 votes or
/// leads. It does by the word on its disk, for nobody tells it anything before there is a leader.
#[test]
fn a_start_gives_the_vote_back_to_a_store_that_was_told() {
    let led = |told| {
        let raft = RaftConfig {
            names_stores: true,
            rebuilt_stores_vote: true,
            ..RaftConfig::default()
        };
        let mut sim = Sim::new(SimConfig::new(5));
        let nodes = [1, 2, 3].map(|_| sim.add_node());
        for (node, id) in nodes.into_iter().zip(1..) {
            starts_with(&mut sim, node, id, Made::ByConfiguration, raft.clone());
        }
        sim.run_for(Duration::from_secs(5));
        for node in nodes {
            crashes(&mut sim, node);
        }
        let env = sim.env(nodes[0]);
        env.clone().spawn("the word", rebuilt(env, told));
        sim.run_for(Duration::from_secs(1));
        crashes(&mut sim, nodes[0]);
        let down = sim.trace_len();
        for (node, id) in nodes.into_iter().zip(1..).take(2) {
            starts_with(&mut sim, node, id, Made::ByConfiguration, raft.clone());
        }
        sim.run_for(Duration::from_secs(10));
        let leads = |record: &TraceRecord| {
            let event = &record.event;
            matches!(event, TraceEvent::RaftLeader { range, .. } if *range == L.get())
        };
        let trace = sim.trace();
        (
            trace[..down].iter().any(leads),
            trace[down..].iter().any(leads),
        )
    };
    let told = led(true);
    assert_eq!(
        told,
        (true, true),
        "L's leaders beside a store that was told"
    );
    let untold = led(false);
    assert_eq!(untold, (true, false), "L's leaders beside one that was not");
}
