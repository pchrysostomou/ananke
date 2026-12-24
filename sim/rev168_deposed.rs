//! Review: a leader of X that the other voters no longer hear, and that node 4 still does, is
//! asked for the move to node 4 at about the time the next leader is. Node 4 was a voter of X
//! before and has its log still, so a round to it takes no snapshot. No node has a bug.

use std::collections::BTreeMap;
use std::time::Duration;

use ananke_env::TraceEvent;
use ananke_env::sim::{SimConfig, TraceRecord};
use ananke_raft::apply::Command;
use ananke_raft::core::RaftConfig;
use ananke_raft::invariants::Checker;
use ananke_shard::invariants;
use bytes::Bytes;

use crate::raft::{leader_of_range, server_addr};
use crate::ranges::fixture::{Cluster, add, config, start};
use crate::ranges::{FIRST_RANGE, ROOT_RANGE};
use crate::{seeds, sweep, traced};

struct Dice(u64);

impl Dice {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (z ^ (z >> 31)) % n
    }
}

/// The leader of X that a record elects.
fn elected(record: &TraceRecord) -> Option<u64> {
    match record.event {
        TraceEvent::RaftLeader {
            range: FIRST_RANGE,
            server,
            ..
        } => Some(server),
        _ => None,
    }
}

fn run(seed: u64) -> (u64, Vec<TraceRecord>) {
    let ms = Duration::from_millis;
    let mut dice = Dice(seed ^ 0xdead_0168);
    let mut simulation = SimConfig::new(seed);
    simulation.net.delay_min = ms(1);
    simulation.net.delay_max = ms(10);
    let mut cluster = Cluster::with_sim(simulation, (1..=4).map(config), start);
    let _ = cluster.call(ROOT_RANGE, add(4, server_addr(4)));
    for voters in [vec![1, 2, 3, 4], vec![1, 2, 3]] {
        let _ = cluster.call(FIRST_RANGE, Command::Change { voters });
        cluster.sim.run_for(ms(700));
    }
    let old = leader_of_range(&cluster.sim, FIRST_RANGE);
    if old == 4 {
        return (old, cluster.sim.trace());
    }
    let stay: Vec<u64> = (1..=3).filter(|node| *node != old).collect();
    let place = |cluster: &Cluster, node: u64| cluster.nodes[node as usize - 1].0;
    let (cut, rest) = (
        place(&cluster, old),
        [place(&cluster, stay[0]), place(&cluster, stay[1])],
    );
    cluster.sim.run_for(ms(dice.below(100)));
    let mut seen = cluster.sim.trace_len();
    cluster.sim.partition(&[cut], &rest);
    for value in 0..4 + dice.below(4) {
        let put = Command::Put {
            key: Bytes::from_static(b"k0"),
            value: Bytes::from(vec![u8::try_from(value).unwrap()]),
        };
        let _ = cluster.soft_call(FIRST_RANGE, put, server_addr(old), ms(1));
    }
    // The old leader is asked once, up to twenty milliseconds after the next one's election,
    // and the next one every two milliseconds from then on. Both are asked for the same voters.
    let behind = dice.below(20);
    let mut ask_old = u64::MAX;
    let mut next = None;
    let mut asks = 0;
    for step in 0..500 {
        let new = cluster.sim.trace_from(seen);
        seen += new.len();
        next = next.or_else(|| new.iter().find_map(elected));
        if next.is_some() && ask_old == u64::MAX {
            ask_old = step + behind;
        }
        let voters = next.map_or_else(|| vec![old, stay[0], 4], |next| vec![old, next, 4]);
        let change = || Command::Change {
            voters: voters.clone(),
        };
        if step == ask_old {
            let _ = cluster.soft_call(FIRST_RANGE, change(), server_addr(old), Duration::ZERO);
        }
        if let Some(next) = next
            && step % 2 == 0
        {
            let _ = cluster.soft_call(FIRST_RANGE, change(), server_addr(next), Duration::ZERO);
            asks += 1;
        }
        if asks == 40 && step > ask_old {
            break;
        }
        cluster.sim.run_for(ms(1));
    }
    cluster.sim.run_for(ms(300));
    cluster.sim.heal();
    cluster.sim.run_for(Duration::from_secs(2));
    (old, cluster.sim.trace())
}

/// Runs for each seed of the tier.
const RUNS: u64 = 20;

/// Every check on every seed, of a correct node.
#[test]
fn a_deposed_leaders_joint_entry_and_check_13() {
    let outcomes = sweep(RUNS * seeds(), |seed| {
        let (old, records) = run(seed);
        let mut raft = Checker::for_membership(3, RaftConfig::default().election_ticks.0);
        raft.extend(traced(&records));
        // How close the run came: the old leader's joint entry, in office, and the first cut of
        // node 4's log.
        let mut in_office = false;
        let mut joint = None;
        let mut cut = None;
        for record in &records {
            match &record.event {
                TraceEvent::RaftLeader { range: FIRST_RANGE, server, .. } if *server == old => {
                    in_office = true;
                }
                TraceEvent::RaftTerm { range: FIRST_RANGE, server, role, .. }
                    if *server == old && *role != "leader" =>
                {
                    in_office = false;
                }
                TraceEvent::RaftTruncate { range: FIRST_RANGE, server: 4, .. } if cut.is_none() => {
                    cut = Some(record.at.as_nanos());
                }
                TraceEvent::RaftConfig { range: FIRST_RANGE, server, joint: true, .. }
                    if *server == old && in_office && joint.is_none() =>
                {
                    joint = Some(record.at.as_nanos());
                }
                _ => {}
            }
        }
        let without_13 = {
            let mut raft = Checker::new(3);
            raft.extend(traced(&records));
            raft.verdict()
        };
        (
            (joint, cut),
            invariants::all_for_moves(&records),
            without_13,
            raft.incoming_voters(),
            raft.incoming_judged(),
        )
    });
    let mut judged = ananke_raft::invariants::IncomingJudged::default();
    for outcome in &outcomes {
        judged += outcome.4;
    }
    println!("{judged}");
    let mut failed: BTreeMap<String, Vec<u64>> = BTreeMap::new();
    let (mut joints, mut cuts) = (0, 0);
    let mut after = Vec::new();
    for (seed, ((joint, cut), range, raft, incoming, _)) in outcomes.into_iter().enumerate() {
        joints += usize::from(joint.is_some());
        cuts += usize::from(cut.is_some());
        if let (Some(joint), Some(cut)) = (joint, cut) {
            after.push((i128::from(cut) - i128::from(joint)) / 1000);
        }
        for (name, said) in [("range layer", range), ("raft but 13", raft), ("check 13", incoming)] {
            if let Err(why) = said {
                println!("seed {seed}: {name}: {why}");
                failed.entry(name.to_owned()).or_default().push(seed as u64);
            }
        }
    }
    after.sort_unstable();
    println!(
        "{} runs; the old leader appended a joint entry on {joints}; 4's log was cut on {cuts}; \
         on both of them on {}, the cut this many microseconds after the entry: first ten {:?}, \
         median {:?}; failed: {failed:?}",
        RUNS * seeds(),
        after.len(),
        &after[..after.len().min(10)],
        after.get(after.len() / 2),
    );
    assert!(failed.is_empty(), "a check failed a correct node: {failed:?}");
}
