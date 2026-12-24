//! A leader names a new voter that is at a later term by then (SHARD.md §8, check 13; #354).
//!
//! The leader is cut off from the other two voters, and they have elected the next one. Both
//! leaders take the same server on. It answers the old leader, and hears the next one while its
//! answer is on the way. The old leader hears a true answer, and its joint entry is right. The
//! server's log belongs to the later term by then, so check 13 has to compare the one it had
//! before. No sweep of the correct node comes to that, because the answer and the next leader's
//! first append have to cross within one message's delay. So nothing here is drawn but the
//! elections and the order of the tasks. Every message takes [`DELAY`], the disk takes no time,
//! and the run asks each leader at the moment that makes the two cross.
// D-216

use std::time::Duration;

use ananke_env::TraceEvent;
use ananke_env::sim::{SimConfig, TraceRecord};
use ananke_raft::ServerId;
use ananke_raft::apply::{Command, Outcome};
use ananke_raft::client::Reply;
use ananke_raft::invariants::{Checker, IncomingJudged};
use bytes::Bytes;

use super::fixture::{Cluster, add, config, start};
use super::{FIRST_RANGE, NODES, ROOT_RANGE};
use crate::raft::{self, server_addr};

/// How long every message takes.
const DELAY: Duration = Duration::from_millis(1);
/// The server that both leaders take on. It was a voter of the range before and is none now.
/// Its replica is still there, so a round to it takes no snapshot.
const TAKEN_ON: u64 = 4;
/// How many seeds the test runs, at every tier: what the run needs is built on each.
const SEEDS: u64 = 20;

/// The run, with the leader that is cut off and the next one.
fn run(seed: u64) -> (u64, u64, Vec<TraceRecord>) {
    let (old, next, _, records) = run_with(seed, Variants::correct(), NodeVariants::correct(), RangeVariants::correct());
    (old, next, records)
}

fn run_with(seed: u64, raft: Variants, node_set: NodeVariants, range: RangeVariants) -> (u64, u64, ananke_env::Instant, Vec<TraceRecord>) {
    let mut sim = SimConfig::new(seed);
    (sim.net.delay_min, sim.net.delay_max) = (DELAY, DELAY);
    // Every node knows every address, so that nobody asks range 0 for one.
    let servers: Vec<_> = (1..=TAKEN_ON)
        .map(|id| (ServerId(id), server_addr(id)))
        .collect();
    let configs = (1..=TAKEN_ON).map(|id| {
        let mut config = config(id);
        config.servers.clone_from(&servers);
        config.raft.variants = raft;
        config.node = node_set;
        config.range_variants = range;
        config
    });
    let mut cluster = Cluster::with_sim(sim, configs, start);
    cluster.call(ROOT_RANGE, add(TAKEN_ON, server_addr(TAKEN_ON)));
    for voters in [vec![1, 2, 3, TAKEN_ON], vec![1, 2, 3]] {
        let asked = cluster.call(FIRST_RANGE, Command::Change { voters });
        assert_eq!(asked, Reply::Outcome(Outcome::Done), "seed {seed}");
        cluster.sim.run_for(Duration::from_millis(700));
    }
    // An entry that the server cannot have, now that it is no voter.
    cluster.write_first_range(&Bytes::from_static(b"k0"), 1);
    let old = raft::leader_of_range(&cluster.sim, FIRST_RANGE);
    let next = old % NODES + 1;
    let node = |id: u64| usize::try_from(id - 1).expect("small");
    let cut_off = cluster.nodes[node(old)].0;
    let others = [next, next % NODES + 1].map(|id| cluster.nodes[node(id)].0);

    // The old leader hears the request after one delay and hands over at once. The next one
    // campaigns after two. The old one is cut off before the vote request reaches it, after
    // three, so it goes on leading its own term.
    let transfer = Command::Transfer { to: next };
    let began = cluster.sim.now();
    cluster.send_at(FIRST_RANGE, transfer, server_addr(old));
    cluster.sim.run_for(DELAY * 5 / 2);
    cluster.sim.partition(&[cut_off], &others);
    // The next leader has to have applied an entry of its own term before it takes a change.
    cluster.sim.run_for(DELAY * 10);

    // The old leader's first append finds the server's log short. The second one carries the
    // round's target and arrives four delays after the request. The answer needs a fifth. The
    // next leader's first append arrives two delays after its own request: between the two.
    let change = || Command::Change {
        voters: vec![old, next, TAKEN_ON],
    };
    cluster.send_at(FIRST_RANGE, change(), server_addr(old));
    cluster.sim.run_for(DELAY * 5 / 2);
    cluster.send_at(FIRST_RANGE, change(), server_addr(next));
    cluster.sim.run_for(DELAY * 10);
    cluster.sim.heal();
    cluster.sim.run_for(Duration::from_secs(1));
    (old, next, began, cluster.sim.trace())
}

/// Check 13 compares the log that the new voter had before it went on, and it passes the run, as
/// every other check does. The voter's term when the old leader names it is the next leader's.
/// Three voters are compared in all: the server was one before, and the next leader takes it on
/// as well.
// D-216
#[test]
fn a_voter_that_went_on_is_judged_by_the_log_it_had_under_the_leader_that_names_it() {
    for seed in 0..SEEDS {
        let (old, next, records) = run(seed);
        let mut term = [0; 5];
        let mut named_at = Vec::new();
        for record in &records {
            match &record.event {
                TraceEvent::RaftTerm {
                    server,
                    range: FIRST_RANGE,
                    term: at,
                    ..
                } => term[usize::try_from(*server).expect("small")] = *at,
                TraceEvent::RaftConfig {
                    server,
                    range: FIRST_RANGE,
                    old: before,
                    new,
                    joint: true,
                    ..
                } if *server == old && new.contains(&TAKEN_ON) && !before.contains(&TAKEN_ON) => {
                    named_at.push((term[usize::try_from(old).expect("small")], term[4]));
                }
                _ => {}
            }
        }
        // The first is from before the cut, when the server became a voter for the first time.
        // The next leader's own joint entry comes behind the second.
        let [_, (led, by_then), ..] = named_at[..] else {
            panic!("seed {seed}: {old} named {TAKEN_ON} at {named_at:?}");
        };
        let of_the_next = term[usize::try_from(next).expect("small")];
        assert!(led < by_then && by_then <= of_the_next, "seed {seed}");

        let mut raft = Checker::for_membership(
            usize::try_from(NODES).expect("small"),
            config(1).raft.election_ticks.0,
        );
        raft.extend(crate::traced(&records));
        assert_eq!(raft.verdict(), Ok(()), "seed {seed}");
        let judged = IncomingJudged {
            voters: 3,
            gone_on: 1,
        };
        assert_eq!(raft.incoming_judged(), judged, "seed {seed}");
        ananke_shard::invariants::all_for_moves(&records).expect("the range layer's checks");
        raft::payload_is_well_formed(&records, &raft::Cluster::Node.hosted())
            .expect("every payload is the node's");
    }
}

use ananke_raft::core::Variants;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;

fn shape(old: u64, next: u64, records: &[TraceRecord]) -> String {
    let mut term = [0; 5];
    let mut named_at = Vec::new();
    for record in records {
        match &record.event {
            TraceEvent::RaftTerm { server, range: FIRST_RANGE, term: at, .. } => term[*server as usize] = *at,
            TraceEvent::RaftConfig { server, range: FIRST_RANGE, old: before, new, joint: true, .. }
                if new.contains(&TAKEN_ON) && !before.contains(&TAKEN_ON) =>
            {
                named_at.push((*server, term[*server as usize], term[4], record.at));
            }
            _ => {}
        }
    }
    let crossed = {
        let olds: Vec<_> = named_at.iter().filter(|n| n.0 == old).collect();
        olds.len() >= 2 && olds[1].1 < olds[1].2
    };
    let mut raft = Checker::for_membership(NODES as usize, config(1).raft.election_ticks.0);
    raft.extend(crate::traced(records));
    let layer = ananke_shard::invariants::all_for_moves(records);
    format!("{} old {old} next {next} terms {:?} named {named_at:?} check13 {:?} verdict {:?} layer {}", if crossed { "CROSSED" } else { "NOT" }, &term[1..], raft.incoming_judged(), raft.verdict(), layer.is_ok())
}

fn text(json: &moirae_trace::Json) -> String {
    let mut out = String::new();
    json.write_to(&mut out).expect("text");
    out
}

#[test]
fn probe_lists() {
    let (r, n, g) = (Variants::correct(), NodeVariants::correct(), RangeVariants::correct());
    let (ra, na, ga) = (crate::raft_as_found(r), crate::node_as_found(n), crate::ranges_as_found(g));
    let mut sets = vec![
        ("correct".to_owned(), r, n, g),
        ("raft".to_owned(), ra, n, g),
        ("node".to_owned(), r, na, g),
        ("ranges".to_owned(), r, n, ga),
        ("all".to_owned(), ra, na, ga),
    ];
    for v in crate::RAFT_AS_FOUND { sets.push((format!("raft {v:?}"), r.with(*v), n, g)); }
    for v in crate::NODE_AS_FOUND { sets.push((format!("node {v:?}"), r, n.with(*v), g)); }
    for v in crate::RANGES_AS_FOUND { sets.push((format!("ranges {v:?}"), r, n, g.with(*v))); }
    for (name, r, n, g) in sets {
        for seed in 0..SEEDS {
            let got = std::panic::catch_unwind(|| run_with(seed, r, n, g));
            match got {
                Ok((old, next, _, records)) => println!("SHAPE {name} seed {seed}: {}", shape(old, next, &records)),
                Err(_) => println!("SHAPE {name} seed {seed}: PANIC"),
            }
        }
    }
}

#[test]
fn probe_trace() {
    let (r, n, g) = (Variants::correct(), NodeVariants::correct(), RangeVariants::correct());
    let (ra, na, ga) = (crate::raft_as_found(r), crate::node_as_found(n), crate::ranges_as_found(g));
    for (name, r, n, g) in [("correct", r, n, g), ("raft", ra, n, g), ("node", r, na, g), ("ranges", r, n, ga), ("all", ra, na, ga)] {
        for seed in [12, 13] {
            let (old, next, began, records) = run_with(seed, r, n, g);
            println!("TRACE {name} {seed} began {began:?} old {old} next {next}");
            for record in &records {
                if record.at < began || record.at > began + DELAY * 40 { continue; }
                let since = record.at.duration_since(began);
                let what = match &record.event {
                    TraceEvent::TaskSpawned { .. } | TraceEvent::TaskPolled { .. } | TraceEvent::TaskCompleted { .. } | TraceEvent::TimeAdvanced { .. } => continue,
                    TraceEvent::MessageSent { id, from, to, payload } => format!("SENT {id:?} {from}->{to} {}", text(&ananke_shard::frame::studio(payload))),
                    TraceEvent::MessageDelivered { id, from, to, .. } => format!("DELIVERED {id:?} {from}->{to}"),
                    TraceEvent::MessageDropped { id, from, to, reason } => format!("DROPPED {id:?} {from}->{to} {reason:?}"),
                    other => format!("{other:?}"),
                };
                println!("TRACE {name} {seed} {since:?} {:?} {what}", record.node.map(|n| n.get()));
            }
        }
    }
}
