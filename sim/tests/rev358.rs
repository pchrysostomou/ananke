//! A review's trial, never merged: this head's checks asked of a sharded workload that moves
//! replicas, each check alone, and the majority rule held to the leaders that stand once the
//! run has been quiet for longer.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use ananke_env::TraceEvent;
use ananke_raft::core::{RaftConfig, Variants};
use ananke_raft::invariants::{self as raft_checks, Checker};
use ananke_shard::invariants::{Fold, folded, folded_for_moves};
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;
use ananke_sim::raft::TimerResets;
use ananke_sim::{seeds, shard, sweep, traced};

/// What one seed says.
struct Row {
    seed: u64,
    /// Each check that failed, with its words.
    failed: Vec<(&'static str, String)>,
    /// Each range that the majority rule and the leaders disagree on, with what the trace holds.
    apart: Vec<String>,
    uniform: bool,
    moves: (u64, u64, u64),
    removed: usize,
    refused: usize,
    skipped: (usize, usize),
    dead_ends: Vec<u64>,
    not_live: usize,
    returned: usize,
    unrouted_appends: usize,
}

fn node(record: &ananke_env::sim::TraceRecord) -> u64 {
    record.node.map_or(0, |id| u64::from(id.get()))
}

fn judged(seed: u64, longer: Duration) -> Row {
    let mut schedule = shard::Schedule::draw(seed);
    schedule.settle += longer;
    let report = shard::run_with(
        seed,
        schedule,
        Variants::correct(),
        NodeVariants::correct(),
        RangeVariants::correct(),
    );
    let checked = &report.checked;
    let records = report.records();
    let mut failed = Vec::new();
    let mut ask = |what: &'static str, verdict: Result<(), String>| {
        if let Err(why) = verdict {
            failed.push((what, why));
        }
    };
    ask("the whole verdict", report.check());
    if checked.stopped.is_none() {
        ask("checks 1 to 4", raft_checks::all(traced(records)));
        ask("check 3", raft_checks::commit_majority(traced(records), 3));
        let folds = folded_for_moves(records);
        for fold in Fold::ALL {
            ask(fold_name(fold), folds.verdict_of(fold));
        }
        ask(
            "the right half",
            folded(records).verdict_of(Fold::RightHalf),
        );
        ask("the folds at the end", folded_for_moves(records).ended());
        ask("the shape", report.shape());
        ask("the meta bound", report.meta_converges());
        ask("the retries", report.retries_take_effect());
        ask("the losses", report.losses_are_named());
        ask("the pre-vote", checked.isolation_keeps_the_term_by_cause());
        ask("K3", checked.writes_keep_their_seq());
        ask("K4", checked.sends_back_to_a_refuser().map(|_| ()));
        if checked.uniform() {
            ask("the write bound", checked.liveness_by_final_range());
        }
        let live = checked.ranges_with_a_majority_up();
        let gaps: Vec<String> = checked
            .timer_gaps(TimerResets::ALL)
            .iter()
            .map(|gap| {
                format!(
                    "server {} range {} since {:?}{}",
                    gap.server,
                    gap.range,
                    gap.since,
                    if live.contains(&gap.range) {
                        ""
                    } else {
                        ", not live"
                    }
                )
            })
            .collect();
        ask(
            "the timers",
            if gaps.is_empty() {
                Ok(())
            } else {
                Err(gaps.join("; "))
            },
        );
        let mut membership = Checker::for_membership(5, RaftConfig::default().election_ticks.0);
        membership.extend(traced(records));
        ask("check 13", membership.incoming_voters());
    }
    let count = |want: fn(&TraceEvent) -> bool| records.iter().filter(|r| want(&r.event)).count();
    let skips = checked.timer_skips();
    let live = checked.ranges_with_a_majority_up();
    Row {
        seed,
        failed,
        apart: if checked.stopped.is_none() {
            apart(&report)
        } else {
            Vec::new()
        },
        uniform: checked.uniform(),
        moves: (
            report.driver.moves_begun,
            report.driver.moves_done,
            report.driver.moves_abandoned,
        ),
        removed: count(|event| matches!(event, TraceEvent::RangeRemoved { .. })),
        refused: count(|event| matches!(event, TraceEvent::RaftRefused { .. })),
        skipped: (skips.non_voters.len(), skips.removed.len()),
        dead_ends: Default::default(),
        not_live: checked.ranges().len() - live.len(),
        returned: count(|event| matches!(event, TraceEvent::PlaceholderRefusalReturned { .. })),
        unrouted_appends: 0,
    }
}

fn fold_name(fold: Fold) -> &'static str {
    match fold {
        Fold::DescriptorAgreement => "check 7",
        Fold::ServingWithinSpan => "check 9",
        Fold::GenerationsRise => "check 10",
        Fold::MetaNeverGoesBack => "check 16",
        Fold::ClientRefreshes => "check 17",
        Fold::RangeIds => "check 18 ids",
        Fold::SplitLineage => "check 18 lineage",
        Fold::PlaceholderGrants => "check 20",
        Fold::Overlap => "check 8 overlap",
        Fold::InstallSpan => "check 8 install",
        Fold::CreatedTwice => "check 8 created twice",
        Fold::RightHalf => "check 8 right half",
        Fold::Tiling => "check 19",
        Fold::ChangeAfterFirstApply => "check 22",
        Fold::RemovalProof => "check 14",
        Fold::ReplicationFactor => "check 15",
        Fold::RemovalDurability => "check 21",
        #[allow(unreachable_patterns)]
        _ => "another fold",
    }
}

/// The ranges that the majority rule calls live and nobody leads in a term it committed in, and
/// those it calls dead though somebody does and committed in the run's last seconds.
fn apart(report: &shard::Report) -> Vec<String> {
    let checked = &report.checked;
    let records = report.records();
    let live = checked.ranges_with_a_majority_up();
    let impaired = checked.impaired_voters();
    let mut office: BTreeMap<(u64, u64), (u64, bool)> = BTreeMap::new();
    let mut committed: BTreeMap<(u64, u64), (u64, u64, Duration)> = BTreeMap::new();
    let mut config: BTreeMap<(u64, u64), String> = BTreeMap::new();
    let mut holds: BTreeMap<(u64, u64), &'static str> = BTreeMap::new();
    let ended = checked.ended;
    for record in records {
        match &record.event {
            TraceEvent::RaftTerm {
                server,
                range,
                term,
                role,
                ..
            } => {
                office.insert((*range, *server), (*term, *role == "leader"));
            }
            TraceEvent::RaftCommit {
                server,
                range,
                term,
                index,
            } => {
                let before_the_end = ended.duration_since(record.at);
                committed.insert((*range, *server), (*term, *index, before_the_end));
            }
            TraceEvent::RaftConfig {
                server,
                range,
                index,
                old,
                new,
                joint,
                learners,
            } => {
                config.insert(
                    (*range, *server),
                    format!(
                        "{old:?}{} learners {learners:?} at {index}",
                        if *joint {
                            format!("/{new:?}")
                        } else {
                            String::new()
                        }
                    ),
                );
            }
            TraceEvent::RangeReplicaCreated { range } => {
                holds.insert((*range, node(record)), "a placeholder");
            }
            TraceEvent::RangeCreated { range, voters, .. } => {
                holds.insert((*range, node(record)), "a replica");
                config.insert(
                    (*range, node(record)),
                    format!("{voters:?} at its creation"),
                );
            }
            TraceEvent::RaftRecovered {
                server,
                range,
                state,
                ..
            } => {
                holds.insert(
                    (*range, *server),
                    match state {
                        ananke_env::RecoveredAs::Refused => "an empty re-seeded replica",
                        ananke_env::RecoveredAs::Quarantined => "a quarantined replica",
                        _ => "a replica",
                    },
                );
            }
            TraceEvent::RangeRemoved { range, .. } => {
                holds.insert((*range, node(record)), "nothing, removed");
                config.remove(&(*range, node(record)));
                office.remove(&(*range, node(record)));
            }
            TraceEvent::RaftRefused { server, .. } => {
                holds.retain(|(_, on), _| on != server);
            }
            TraceEvent::NodeCrashed { node } => {
                let crashed = u64::from(node.get());
                office.retain(|&(_, server), _| server != crashed);
            }
            _ => {}
        }
    }
    let mut out = Vec::new();
    for range in checked.ranges() {
        let of = |map: &BTreeMap<(u64, u64), (u64, bool)>| -> Vec<(u64, u64, bool)> {
            map.range((range, 0)..=(range, u64::MAX))
                .map(|(&(_, server), &(term, leads))| (server, term, leads))
                .collect()
        };
        let terms = of(&office);
        let newest = terms.iter().map(|&(_, term, _)| term).max().unwrap_or(0);
        let leader = terms
            .iter()
            .find(|&&(_, term, leads)| leads && term == newest)
            .map(|t| t.0);
        let serves = leader.is_some_and(|server| {
            committed
                .get(&(range, server))
                .is_some_and(|&(term, _, _)| term == newest)
        });
        let called = live.contains(&range);
        if called == serves {
            continue;
        }
        let servers: BTreeSet<u64> = holds
            .range((range, 0)..=(range, u64::MAX))
            .map(|(&(_, server), _)| server)
            .chain(1..=5)
            .collect();
        let each: Vec<String> = servers
            .into_iter()
            .filter_map(|server| {
                let replica = (range, server);
                let held = holds.get(&replica)?;
                Some(format!(
                    "node {server} {held}, term {:?}, config {}, last commit {:?}",
                    office.get(&replica),
                    config.get(&replica).map_or("none", String::as_str),
                    committed.get(&replica),
                ))
            })
            .collect();
        out.push(format!(
            "range {range} called {}, leader {leader:?} of term {newest}, serves {serves}, impaired {:?}: {}",
            if called { "live" } else { "not live" },
            impaired.get(&range),
            each.join(" | ")
        ));
    }
    out
}

fn told(name: &str, from: u64, longer: Duration) {
    let rows = sweep(seeds(), |at| judged(from + at, longer));
    let mut by_check: BTreeMap<&str, Vec<u64>> = BTreeMap::new();
    for row in &rows {
        for (what, why) in &row.failed {
            by_check.entry(what).or_default().push(row.seed);
            let why: String = why.chars().take(700).collect();
            println!(
                "rev358 {name} seed {} uniform {} FAILS {what}: {why}",
                row.seed, row.uniform
            );
        }
        for line in &row.apart {
            let line: String = line.chars().take(1400).collect();
            println!(
                "rev358 {name} seed {} uniform {} APART {line}",
                row.seed, row.uniform
            );
        }
        if !row.dead_ends.is_empty() {
            println!(
                "rev358 {name} seed {} DEAD ENDS {:?}",
                row.seed, row.dead_ends
            );
        }
    }
    let sum = |of: fn(&Row) -> usize| rows.iter().map(of).sum::<usize>();
    let on = |of: fn(&Row) -> usize| rows.iter().filter(|row| of(row) > 0).count();
    println!(
        "rev358 {name} OVER {} seeds from {from}: {} uniform, moves begun {} done {} abandoned {}, \
         removals {} on {} seeds, refusals {} on {} seeds, timer skips non-voters {} on {} seeds and \
         removed {} on {} seeds, dead ends {} on {} seeds, ranges not live {} on {} seeds, \
         rejections returned {} on {} seeds, apart {} on {} seeds, unrouted {}",
        rows.len(),
        rows.iter().filter(|row| row.uniform).count(),
        rows.iter().map(|row| row.moves.0).sum::<u64>(),
        rows.iter().map(|row| row.moves.1).sum::<u64>(),
        rows.iter().map(|row| row.moves.2).sum::<u64>(),
        sum(|row| row.removed),
        on(|row| row.removed),
        sum(|row| row.refused),
        on(|row| row.refused),
        sum(|row| row.skipped.0),
        on(|row| row.skipped.0),
        sum(|row| row.skipped.1),
        on(|row| row.skipped.1),
        sum(|row| row.dead_ends.len()),
        on(|row| row.dead_ends.len()),
        sum(|row| row.not_live),
        on(|row| row.not_live),
        sum(|row| row.returned),
        on(|row| row.returned),
        sum(|row| row.apart.len()),
        on(|row| row.apart.len()),
        sum(|row| row.unrouted_appends),
    );
    for (what, seeds) in by_check {
        println!(
            "rev358 {name} CHECK {what} failed on {} seeds: {seeds:?}",
            seeds.len()
        );
    }
}

const LONGER: Duration = Duration::from_secs(4);

#[test]
fn the_sweep_as_drawn_from_0() {
    told("as drawn", 0, Duration::ZERO);
}

#[test]
fn the_sweep_as_drawn_from_1000() {
    told("as drawn", 1000, Duration::ZERO);
}

#[test]
fn the_sweep_as_drawn_from_2000() {
    told("as drawn", 2000, Duration::ZERO);
}

#[test]
fn the_sweep_as_drawn_from_3000() {
    told("as drawn", 3000, Duration::ZERO);
}

#[test]
fn the_sweep_as_drawn_from_4000() {
    told("as drawn", 4000, Duration::ZERO);
}

#[test]
fn the_sweep_as_drawn_from_5000() {
    told("as drawn", 5000, Duration::ZERO);
}

#[test]
fn the_sweep_quiet_for_longer_from_0() {
    told("longer", 0, LONGER);
}

#[test]
fn the_sweep_quiet_for_longer_from_1000() {
    told("longer", 1000, LONGER);
}

/// For each range that the rule calls live and nobody leads, with two voters able that both
/// hold a replica: what each of the two sent the other since its last start, what it asked
/// range 0 for, and whether range 0 has a leader.
fn routes(seed: u64) {
    use ananke_raft::apply::{Command, Outcome};
    use ananke_raft::client::Reply;
    use ananke_shard::client::{RangedRequest, RangedResponse};
    use ananke_sim::raft::{messages_of, server_addr};
    let mut schedule = shard::Schedule::draw(seed);
    schedule.settle += LONGER;
    let report = shard::run_with(
        seed,
        schedule,
        Variants::correct(),
        NodeVariants::correct(),
        RangeVariants::correct(),
    );
    let checked = &report.checked;
    let records = report.records();
    let live = checked.ranges_with_a_majority_up();
    let impaired = checked.impaired_voters();
    println!(
        "rev358 routes seed {seed} uniform {} verdict {:?}: range 0 live {}, its last leader {:?}, \
         run ended {:?}, last heal {:?}",
        checked.uniform(),
        report.check().err(),
        live.contains(&0),
        records.iter().rev().find_map(|r| match r.event {
            TraceEvent::RaftLeader {
                server,
                range: 0,
                term,
                ..
            } => Some((server, term, r.at)),
            _ => None,
        }),
        checked.ended,
        checked.last_heal,
    );
    for line in apart(&report)
        .iter()
        .filter(|line| line.contains("called live"))
    {
        let range: u64 = line
            .split(' ')
            .nth(1)
            .expect("the range")
            .parse()
            .expect("a number");
        // The voters, as the rule reads them: those of the last configuration traced by a
        // voter of it that is not impaired.
        let mut voters: Vec<u64> = Vec::new();
        for record in records {
            if let TraceEvent::RaftConfig {
                server,
                range: of,
                old,
                joint: false,
                ..
            } = &record.event
                && *of == range
                && !impaired.get(&range).is_some_and(|out| out.contains(server))
            {
                voters = old.clone();
            }
            if let TraceEvent::RangeCreated {
                range: of,
                voters: named,
                ..
            } = &record.event
                && *of == range
            {
                voters = named.clone();
            }
        }
        let able: Vec<u64> = voters
            .iter()
            .copied()
            .filter(|v| !impaired.get(&range).is_some_and(|out| out.contains(v)))
            .collect();
        println!("rev358 routes seed {seed} range {range} voters {voters:?} able {able:?}: {line}");
        for &one in &able {
            let started = records
                .iter()
                .rposition(|r| matches!(r.event, TraceEvent::NodeCrashed { node } if u64::from(node.get()) == one))
                .unwrap_or(0);
            for &two in able.iter().filter(|two| **two != one) {
                let (mut frames, mut of_range, mut asked, mut answered) = (0, 0, 0, 0);
                let mut kinds: BTreeMap<&str, usize> = BTreeMap::new();
                for record in &records[started..] {
                    let TraceEvent::MessageSent {
                        from, to, payload, ..
                    } = &record.event
                    else {
                        continue;
                    };
                    if *from == server_addr(one) && *to == server_addr(two) {
                        frames += 1;
                        for (of, message) in messages_of(payload) {
                            if of == range {
                                of_range += 1;
                                *kinds.entry(message.kind()).or_default() += 1;
                            }
                        }
                    }
                    if *from == server_addr(one)
                        && RangedRequest::decode(payload.clone()).is_ok_and(|request| {
                            matches!(request.request.command, Command::LookupNode { node } if node == two)
                        })
                    {
                        asked += 1;
                    }
                    if RangedResponse::decode(payload.clone()).is_ok_and(|answer| {
                        answer.range.get() == 0
                            && answer.response.seq == two
                            && matches!(answer.response.reply, Reply::Outcome(Outcome::Value(Some(ref at)))
                                if *at == server_addr(two).to_string())
                    }) && *to == server_addr(one)
                    {
                        answered += 1;
                    }
                }
                println!(
                    "rev358 routes seed {seed} range {range} node {one} to node {two} since its last \
                     start at {:?}: {frames} frames, {of_range} messages of the range {kinds:?}, \
                     asked range 0 {asked} times for the address, {answered} answers",
                    records[started].at
                );
            }
        }
    }
}

#[test]
fn the_routes_of_the_voters_that_elect_nobody() {
    for seed in [1037, 1282, 1326, 1478] {
        routes(seed);
    }
}

#[test]
fn the_routes_of_the_uniform_seeds_that_elect_nobody() {
    for seed in [4161, 2629, 2512, 2053] {
        routes(seed);
    }
}

/// Seed 4126: every record that places or bounds `RANGE` on any node, and what node 3 applied
/// of it near the refusal.
#[test]
fn what_seed_4126_says_of_range_27() {
    const RANGE: u64 = 27;
    let report = shard::run_with(
        4126,
        shard::Schedule::draw(4126),
        Variants::correct(),
        NodeVariants::correct(),
        RangeVariants::correct(),
    );
    println!("rev358 4126 verdict {:?}", report.check());
    println!("rev358 4126 schedule {:?}", report.schedule.actions);
    for record in report.records() {
        let on = node(record);
        let say = match &record.event {
            TraceEvent::RangeCreated { range, .. } => *range == RANGE,
            TraceEvent::RangeDescriptor { range, .. } => *range == RANGE,
            TraceEvent::RangeSplit { range, right, .. } => *range == RANGE || *right == RANGE,
            TraceEvent::RangesRestated { .. }
            | TraceEvent::RaftRefused { .. }
            | TraceEvent::NodeCrashed { .. }
            | TraceEvent::NodeRestarted { .. } => true,
            TraceEvent::RaftRecovered { range, .. }
            | TraceEvent::RaftReseeded { range, .. }
            | TraceEvent::RaftConfig { range, .. }
            | TraceEvent::RaftLeader { range, .. }
            | TraceEvent::RangeReplicaCreated { range }
            | TraceEvent::RaftSnapshot { range, .. } => *range == RANGE,
            TraceEvent::RaftApply {
                server,
                range,
                index,
                ..
            } => *range == RANGE && (*server == 3 && *index > 100 || *index == 124),
            TraceEvent::SpanInstalled { .. } => on == 3,
            _ => false,
        };
        if say {
            let mut line = format!("{:?}", record.event);
            line.truncate(420);
            println!(
                "rev358 4126 {:?} decided {:?} node {on}: {line}",
                record.at, record.decided
            );
        }
    }
}

/// The later seeds whose routes were not read yet.
#[test]
fn the_routes_of_the_rest() {
    for seed in [2006, 2191, 2647, 2959, 3722, 3771, 4591, 4875, 5741] {
        routes(seed);
    }
}

/// Every seed from 2000 to 5999 with such a range, as drawn: the whole verdict and what the
/// rule says of the ranges nobody leads.
#[test]
fn the_verdicts_of_the_thirteen() {
    for seed in [
        2006, 2053, 2191, 2512, 2629, 2647, 2959, 3722, 3771, 4161, 4591, 4875, 5741,
    ] {
        let report = shard::run_with(
            seed,
            shard::Schedule::draw(seed),
            Variants::correct(),
            NodeVariants::correct(),
            RangeVariants::correct(),
        );
        let live = report.checked.ranges_with_a_majority_up();
        let asked: std::collections::BTreeSet<u64> = report
            .checked
            .history
            .ops
            .iter()
            .map(|op| report.checked.final_range_of(op.op.key()))
            .collect();
        println!(
            "rev358 thirteen seed {seed} uniform {} verdict {:?} write bound {:?}; the rule calls \
             live {live:?}; the clients' keys end on ranges {asked:?}",
            report.checked.uniform(),
            report.check().err(),
            report.checked.liveness_by_final_range().err(),
        );
        for line in apart(&report) {
            println!("rev358 thirteen seed {seed} {line}");
        }
    }
}

/// What the askers of three seeds that fail the retry check asked, and what they were
/// answered.
#[test]
fn the_askers_with_no_answer() {
    use ananke_raft::apply::Command;
    use ananke_shard::client::{RangedRequest, RangedResponse};
    for seed in [73, 1680, 2445] {
        let report = shard::run_with(
            seed,
            shard::Schedule::draw(seed),
            Variants::correct(),
            NodeVariants::correct(),
            RangeVariants::correct(),
        );
        println!(
            "rev358 askers seed {seed} verdict {:?} last heal {:?} actions {:?}",
            report.check().err(),
            report.checked.last_heal,
            report.schedule.actions
        );
        for retried in report.retries_asked() {
            println!("rev358 askers seed {seed} {retried:?}");
            for record in report.records() {
                match &record.event {
                    TraceEvent::RangeDescriptor {
                        range,
                        index,
                        generation,
                        voters,
                        ..
                    } if *range == retried.range => {
                        println!(
                            "rev358 askers seed {seed} {:?} node {} descriptor of {range} at {index} \
                             generation {generation} voters {voters:?}",
                            record.at,
                            node(record)
                        );
                    }
                    TraceEvent::RaftLeader {
                        server,
                        range,
                        term,
                        ..
                    } if *range == retried.range => {
                        println!(
                            "rev358 askers seed {seed} {:?} server {server} leads {range} in term {term}",
                            record.at
                        );
                    }
                    TraceEvent::MessageSent {
                        from, to, payload, ..
                    } => {
                        if let Ok(ask) = RangedRequest::decode(payload.clone())
                            && ask.range.get() == retried.range
                            && matches!(&ask.request.command, Command::Split { key, .. } if *key == retried.key)
                        {
                            println!(
                                "rev358 askers seed {seed} {:?} asks {to} number {} generation {}",
                                record.at, ask.request.seq, ask.generation
                            );
                        } else if let Ok(answer) = RangedResponse::decode(payload.clone())
                            && answer.range.get() == retried.range
                            && from.ip() != to.ip()
                            && matches!(
                                &answer.response.reply,
                                ananke_raft::client::Reply::RangeMismatch { .. }
                                    | ananke_raft::client::Reply::NotLeader { .. }
                                    | ananke_raft::client::Reply::Outcome(
                                        ananke_raft::apply::Outcome::Refused(_)
                                    )
                            )
                            && u64::from(record.node.map_or(0, |n| n.get())) <= shard::NODES
                        {
                            let mut reply = format!("{:?}", answer.response.reply);
                            reply.truncate(160);
                            println!(
                                "rev358 askers seed {seed} {:?} {from} answers {to} number {}: {reply}",
                                record.at, answer.response.seq
                            );
                        }
                    }
                    _ => {}
                }
            }
        }
    }
}

/// Why a joined node that leads a range has no range id for its whole window: its refills, range
/// 0's answers to them, the leases, and who leads range 0.
#[test]
fn the_refills_of_the_joined_leader() {
    use ananke_raft::ServerId;
    use ananke_raft::apply::Command;
    use ananke_shard::client::{RangedRequest, RangedResponse};
    use ananke_shard::server::meta_client;
    for (seed, joined) in [(73, 4), (1680, 5), (2445, 5)] {
        let report = shard::run_with(
            seed,
            shard::Schedule::draw(seed),
            Variants::correct(),
            NodeVariants::correct(),
            RangeVariants::correct(),
        );
        let mut delivered = std::collections::BTreeSet::new();
        for record in report.records() {
            if let TraceEvent::MessageDelivered { id, .. } = &record.event {
                delivered.insert(*id);
            }
        }
        println!(
            "rev358 refills seed {seed} verdict {:?} faults {:?}",
            report.check().err(),
            report.schedule.faults
        );
        for record in report.records() {
            let on = node(record);
            let line = match &record.event {
                TraceEvent::MessageSent {
                    id,
                    from,
                    to,
                    payload,
                    ..
                } => {
                    let got = delivered.contains(id);
                    if let Ok(ask) = RangedRequest::decode(payload.clone()) {
                        match ask.request.command {
                            Command::Refill { node, run } if node == joined => Some(format!(
                                "{from} asks {to} for ids, number {} run {run}, delivered {got}",
                                ask.request.seq
                            )),
                            _ => None,
                        }
                    } else if let Ok(answer) = RangedResponse::decode(payload.clone())
                        && answer.range.get() == 0
                        && answer.response.client == meta_client(ServerId(joined))
                    {
                        let mut reply = format!("{:?}", answer.response.reply);
                        reply.truncate(140);
                        Some(format!(
                            "{from} answers {to} number {}: {reply}, delivered {got}",
                            answer.response.seq
                        ))
                    } else {
                        None
                    }
                }
                TraceEvent::RangeIdsLeased {
                    node,
                    run,
                    first,
                    last,
                    index,
                } if *node == joined => Some(format!(
                    "node {on} applied the lease of {first} to {last} to run {run} at {index}"
                )),
                TraceEvent::RaftLeader {
                    server,
                    range: 0,
                    term,
                    ..
                } => Some(format!("server {server} leads range 0 in term {term}")),
                TraceEvent::NodeCrashed { node } => Some(format!("{node:?} crashed")),
                TraceEvent::NodeRestarted { node } => Some(format!("{node:?} restarted")),
                TraceEvent::RaftRefused { server, reason } => {
                    Some(format!("{server} refused: {reason}"))
                }
                TraceEvent::RangesRestated { ranges, run, .. } => {
                    Some(format!("node {on} restated {ranges:?} in run {run}"))
                }
                TraceEvent::RangeSplit {
                    range,
                    right,
                    index,
                    ..
                } => Some(format!(
                    "node {on} split {range} at {index}, right half {right}"
                )),
                _ => None,
            };
            if let Some(line) = line {
                println!("rev358 refills seed {seed} {:?} {line}", record.at);
            }
        }
    }
    // The pair that matters on two seeds whose routes were read from a re-seeded voter's
    // configuration: node 2 and the joined voter.
    for (seed, range, joined) in [(2959, 2, 5), (5741, 2, 4)] {
        let report = shard::run_with(
            seed,
            shard::Schedule::draw(seed),
            Variants::correct(),
            NodeVariants::correct(),
            RangeVariants::correct(),
        );
        let records = report.records();
        let started = records
            .iter()
            .rposition(|r| matches!(r.event, TraceEvent::NodeCrashed { node } if u64::from(node.get()) == 2))
            .unwrap_or(0);
        let (mut of_range, mut asked, mut heard) = (0, 0, 0);
        for record in &records[started..] {
            if let TraceEvent::MessageSent {
                from, to, payload, ..
            } = &record.event
            {
                let of = ananke_sim::raft::messages_of(payload)
                    .iter()
                    .filter(|(of, _)| *of == range)
                    .count();
                if *from == ananke_sim::raft::server_addr(2)
                    && *to == ananke_sim::raft::server_addr(joined)
                {
                    of_range += of;
                }
                if *from == ananke_sim::raft::server_addr(joined)
                    && *to == ananke_sim::raft::server_addr(2)
                {
                    heard += of;
                }
                if *from == ananke_sim::raft::server_addr(2)
                    && RangedRequest::decode(payload.clone()).is_ok_and(|request| {
                        matches!(request.request.command, Command::LookupNode { node } if node == joined)
                    })
                {
                    asked += 1;
                }
            }
        }
        println!(
            "rev358 pair seed {seed} range {range}: since node 2's last start at {:?} it sent node {joined} \
             {of_range} messages of the range and got {heard}, and asked range 0 {asked} times for the address",
            records[started].at
        );
    }
}

/// Seed 4126's trace as it is, and with one record moved: node 3's refusal of index 124 of range
/// 27 placed after the first record in which a node traces the split at index 122 as a change.
#[test]
fn seed_4126_with_the_split_traced_first() {
    use ananke_shard::invariants::{Fold, folded};
    let report = shard::run_with(
        4126,
        shard::Schedule::draw(4126),
        Variants::correct(),
        NodeVariants::correct(),
        RangeVariants::correct(),
    );
    let records = report.records();
    let refusal = records
        .iter()
        .position(|r| {
            matches!(
                r.event,
                TraceEvent::RaftApply {
                    server: 3,
                    range: 27,
                    index: 124,
                    ..
                }
            )
        })
        .expect("node 3 applied index 124");
    let stated = records
        .iter()
        .position(|r| {
            matches!(
                r.event,
                TraceEvent::RangeDescriptor {
                    range: 27,
                    index: 122,
                    ..
                }
            )
        })
        .expect("node 3 restated the split");
    let split = records
        .iter()
        .position(|r| {
            node(r) == 1
                && matches!(
                    r.event,
                    TraceEvent::RangeDescriptor {
                        range: 27,
                        index: 122,
                        ..
                    }
                )
        })
        .expect("node 1 traced the split");
    println!(
        "rev358 moved: node {} restated the split at {:?}, node 3 refused index 124 at {:?}, node 1 traced the split at {:?}",
        node(&records[stated]),
        records[stated].at,
        records[refusal].at,
        records[split].at
    );
    assert!(stated < refusal && refusal < split);
    let as_it_is = folded(records).verdict_of(Fold::ServingWithinSpan);
    println!("rev358 moved: check 9 on the trace as it is: {as_it_is:?}");
    let mut moved = records.to_vec();
    let record = moved.remove(refusal);
    moved.insert(split, record);
    let after = folded(&moved).verdict_of(Fold::ServingWithinSpan);
    println!("rev358 moved: check 9 with the refusal after node 1's record: {after:?}");
    assert!(as_it_is.is_err() && after.is_ok());
}

#[test]
fn the_reads_of_seed_4668() {
    let report = shard::run_with(
        4668,
        shard::Schedule::draw(4668),
        Variants::correct(),
        NodeVariants::correct(),
        RangeVariants::correct(),
    );
    println!("rev358 reads seed 4668 verdict {:?}", report.check().err());
}

/// One refill of a node: its run, the number it asks under, and what the trace has of it.
struct Refill {
    node: u64,
    run: u64,
    number: u64,
    first: ananke_env::Instant,
    last: ananke_env::Instant,
    asks: usize,
    asked: BTreeSet<String>,
    leases: Vec<ananke_env::Instant>,
    sent: usize,
    heard: Option<ananke_env::Instant>,
    end: ananke_env::Instant,
    /// Whether the node's own crash, and not the run's end, ended it.
    crashed: bool,
}

/// Every refill of every node in `report`.
fn refills(report: &shard::Report) -> Vec<Refill> {
    use ananke_raft::ServerId;
    use ananke_raft::apply::{Command, Outcome};
    use ananke_raft::client::Reply;
    use ananke_shard::client::{RangedRequest, RangedResponse};
    use ananke_shard::server::meta_client;
    let records = report.records();
    let mut delivered = BTreeMap::new();
    for record in records {
        if let TraceEvent::MessageDelivered { id, .. } = &record.event {
            delivered.insert(*id, record.at);
        }
    }
    let end = records.last().expect("a trace").at;
    let mut found: Vec<Refill> = Vec::new();
    for record in records {
        match &record.event {
            TraceEvent::MessageSent {
                id, to, payload, ..
            } => {
                if let Ok(ask) = RangedRequest::decode(payload.clone()) {
                    let Command::Refill { node, run } = ask.request.command else {
                        continue;
                    };
                    let number = ask.request.seq;
                    match found
                        .iter_mut()
                        .find(|r| (r.node, r.run, r.number) == (node, run, number))
                    {
                        Some(refill) => {
                            refill.last = record.at;
                            refill.asks += 1;
                            refill.asked.insert(to.to_string());
                        }
                        None => found.push(Refill {
                            node,
                            run,
                            number,
                            first: record.at,
                            last: record.at,
                            asks: 1,
                            asked: BTreeSet::from([to.to_string()]),
                            leases: Vec::new(),
                            sent: 0,
                            heard: None,
                            end,
                            crashed: false,
                        }),
                    }
                } else if let Ok(answer) = RangedResponse::decode(payload.clone())
                    && answer.range.get() == 0
                    && matches!(
                        &answer.response.reply,
                        Reply::Outcome(Outcome::Value(Some(_)))
                    )
                {
                    for refill in &mut found {
                        if answer.response.client == meta_client(ServerId(refill.node))
                            && answer.response.seq == refill.number
                        {
                            refill.sent += 1;
                            if let Some(at) = delivered.get(id)
                                && refill.heard.is_none_or(|heard| *at < heard)
                                && *at <= refill.end
                            {
                                refill.heard = Some(*at);
                            }
                        }
                    }
                }
            }
            TraceEvent::RangeIdsLeased { node, run, .. } => {
                // The open refill of that run, which the lease is for.
                if let Some(refill) = found.iter_mut().rfind(|r| {
                    (r.node, r.run) == (*node, *run) && r.heard.is_none_or(|h| h > record.at)
                }) {
                    refill.leases.push(record.at);
                }
            }
            TraceEvent::NodeCrashed { node } => {
                for refill in &mut found {
                    if refill.node == u64::from(node.get()) && refill.end == end {
                        refill.end = record.at;
                        refill.crashed = true;
                    }
                }
            }
            _ => {}
        }
    }
    found
}

/// How long `refill` went on after its first lease, and whether an answer ended it.
fn after_its_lease(refill: &Refill) -> Option<(Duration, bool)> {
    let first = *refill.leases.first()?;
    Some(match refill.heard {
        Some(heard) => (heard.duration_since(first), true),
        None => (refill.end.duration_since(first), false),
    })
}

/// A run of the workload with moves, on the correct node or on the one before D-209 and D-210.
fn moved(seed: u64, before: bool) -> shard::Report {
    use ananke_shard::range_variant::RangeVariant;
    let ranges = if before {
        RangeVariants::of(&[
            RangeVariant::AppliedCopyDropped,
            RangeVariant::MetaHintOutlivesItsLeader,
            RangeVariant::RefillTurnMovesTwice,
        ])
    } else {
        RangeVariants::correct()
    };
    shard::run_with(
        seed,
        shard::Schedule::draw(seed),
        Variants::correct(),
        NodeVariants::correct(),
        ranges,
    )
}

/// The refills of `from..from + 1000`, and the ones that a lease was granted for and that no
/// answer ended for a second or more.
fn grants(from: u64, before: bool) {
    let name = if before { "before" } else { "correct" };
    let rows = sweep(1_000, |n| {
        let seed = from + n;
        let report = moved(seed, before);
        let all = refills(&report);
        let mut told = Vec::new();
        let (mut asked, mut leased, mut twice, mut heard) = (0usize, 0usize, 0usize, 0usize);
        let mut longest = Duration::ZERO;
        for refill in &all {
            asked += 1;
            let Some((after, ended)) = after_its_lease(refill) else {
                continue;
            };
            leased += 1;
            heard += usize::from(ended);
            twice += usize::from(refill.sent > 1);
            if ended {
                longest = longest.max(after);
            }
            if after >= Duration::from_secs(1) {
                told.push(format!(
                    "node {} asked {} times of {:?} from {:?} to {:?}, first lease at {:?}, {} \
                     answers sent, {} for {after:?}, crashed {}",
                    refill.node,
                    refill.asks,
                    refill.asked,
                    refill.first,
                    refill.last,
                    refill.leases[0],
                    refill.sent,
                    if ended {
                        "heard at last after it went without"
                    } else {
                        "UNHEARD"
                    },
                    refill.crashed
                ));
            }
        }
        let verdict = report.check().err();
        let want = verdict
            .as_ref()
            .is_some_and(|why| why.contains("NoRangeId"));
        (
            seed,
            asked,
            leased,
            twice,
            heard,
            longest,
            told,
            want,
            verdict,
            report.driver.moves_done,
        )
    });
    let mut whole = (0, 0, 0, 0, 0, 0, 0, 0);
    let mut longest = (Duration::ZERO, 0);
    for (seed, asked, leased, twice, heard, long, told, want, verdict, moves) in rows {
        whole.0 += asked;
        whole.1 += leased;
        whole.2 += twice;
        whole.3 += heard;
        whole.4 += told.iter().filter(|line| line.contains("UNHEARD")).count();
        whole.5 += told.len();
        whole.6 += usize::from(want);
        whole.7 += moves;
        longest = longest.max((long, seed));
        for line in told {
            println!("rev358 grants {name} seed {seed}: {line}");
        }
        if let Some(why) = verdict {
            println!(
                "rev358 grants {name} seed {seed} verdict: {}",
                why.chars().take(300).collect::<String>()
            );
        }
    }
    println!(
        "rev358 grants {name} {from}: {} refills, {} with a lease, {} answered more than once, {} heard, \
         {} unheard for a second after their lease, {} slow or unheard, longest heard {:?} on seed {}, \
         {} seeds fail for want of an id, {} moves done",
        whole.0,
        whole.1,
        whole.2,
        whole.3,
        whole.4,
        whole.5,
        longest.0,
        longest.1,
        whole.6,
        whole.7
    );
}

#[test]
fn grants_correct_from_0() {
    grants(0, false);
}
#[test]
fn grants_correct_from_1000() {
    grants(1000, false);
}
#[test]
fn grants_correct_from_2000() {
    grants(2000, false);
}
#[test]
fn grants_before_from_0() {
    grants(0, true);
}

/// The three seeds, each refill of every node, on the correct node and on the one before.
#[test]
fn grants_of_the_three_seeds() {
    for seed in [73, 1680, 2445] {
        for before in [false, true] {
            let report = moved(seed, before);
            println!(
                "rev358 three seed {seed} before {before} verdict {:?} moves {} no-range-id {}",
                report.check().err(),
                report.driver.moves_done,
                report.no_range_ids().len()
            );
            for r in refills(&report) {
                println!(
                    "rev358 three seed {seed} before {before} node {} run {} number {}: {} asks of {:?} \
                     from {:?} to {:?}, leases {:?}, {} answers sent, heard {:?}, ended {:?} by a crash {}",
                    r.node,
                    r.run,
                    r.number,
                    r.asks,
                    r.asked,
                    r.first,
                    r.last,
                    r.leases,
                    r.sent,
                    r.heard,
                    r.end,
                    r.crashed
                );
            }
        }
    }
}
