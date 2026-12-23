//! What a node asks about a silent replica of its own (SHARD.md §7, Q27).
// D-166

use ananke_env::sim::{Sim, SimConfig};

use super::*;

/// The range server 1 holds, over the user keys `k0` to `k9`.
const X: RangeId = RangeId(2);

fn servers(ids: &[u64]) -> Vec<ServerId> {
    ids.iter().copied().map(ServerId).collect()
}

/// Where node `id` listens.
fn at(id: u64) -> SocketAddr {
    format!("10.0.0.{id}:7000").parse().expect("an address")
}

/// A run's collection reads are numbered from the nonce the run drew, which its start states:
/// the first carries the number after it. So a leader's answer says which run of its asker it
/// was given to. Servers 2 and 3 never start, so X's replica hears no leader in either run and
/// each run's collector asks.
#[test]
fn the_first_collection_read_of_a_start_carries_the_number_after_its_run() {
    let mut sim = Sim::new(SimConfig::new(7));
    let node = sim.add_node();
    for starts in 1..=2 {
        if starts > 1 {
            sim.crash(node);
            sim.restart(node);
        }
        let env = sim.env(node);
        env.clone().spawn("node", async move {
            let config = ServerConfig {
                id: ServerId(1),
                listen: at(1),
                servers: [1, 2, 3].map(|id| (ServerId(id), at(id))).to_vec(),
                ranges: vec![Range {
                    id: X,
                    start: Bytes::from_static(b"k0"),
                    end: Bytes::from_static(b"k9"),
                }],
                bootstrap: servers(&[1, 2, 3]),
                raft: RaftConfig::default(),
                engine: EngineConfig::new(PathBuf::from("/n1")),
                inbox_bytes: 1 << 20,
                snapshot_cap: 4,
                id_block: 8,
                refill_at: 2,
                node: NodeVariants::correct(),
                range_variants: RangeVariants::correct(),
            };
            run(env, config).await.expect("the node runs");
        });
        sim.run_for(Duration::from_secs(5));
    }

    let mut stated = None;
    let mut firsts = Vec::new();
    for record in sim.trace() {
        match record.event {
            TraceEvent::RangesRestated { run, .. } => stated = Some(run),
            TraceEvent::MessageSent { payload, .. } => {
                if let Ok(read) = CollectionRead::decode(payload)
                    && let Some(run) = stated.take()
                {
                    assert_eq!(read.asker, ServerId(1));
                    firsts.push((run, read.request.seq));
                }
            }
            _ => {}
        }
    }
    let [first, second] = firsts[..] else {
        panic!("the collector asks in each run: {firsts:?}")
    };
    for (run, seq) in [first, second] {
        assert_eq!(seq, run.wrapping_add(1));
    }
    assert_ne!(first.0, second.0, "the runs draw different nonces");
}
