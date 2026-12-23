//! A reviewer's, for a private trial only: what the traces of a sweep say of every request that a
//! node's `meta` task sends. Is one ever dropped with no answer, sent after its answer, sent in a
//! burst, or kept from a leader that stands and can be reached?
use std::collections::{BTreeMap, BTreeSet};

use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, NodeId, TraceEvent};
use ananke_raft::client::Reply;
use ananke_raft::core::Variants;
use ananke_raft::{Command, ServerId};
use ananke_shard::client::{RangedRequest, RangedResponse};
use ananke_shard::descriptor::RangeDescriptor;
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_shard::server::meta_client;
use ananke_shard::variant::NodeVariants;
use ananke_sim::raft::server_addr;
use ananke_sim::{raft, shard, sweep};

const MS: u64 = 1_000_000;
const SERVERS: u64 = 5;
/// The first seed: nobody has run these.
const FROM: u64 = 300_000;

/// One request of one node's task.
#[derive(Default)]
struct Asked {
    node: u64,
    /// The user range whose descriptor it carries, or `None` for a refill.
    of: Option<u64>,
    /// When it was sent, and to which server.
    sends: Vec<(u64, u64)>,
    /// When its first outcome reached the node.
    answered: Option<u64>,
    /// The sends in a row that passed one leader: its term, how often its link to the node had
    /// been cut by then, the first of them and how many.
    row: Option<(u64, u64, u64, u64)>,
    worst: (u64, String),
}

#[derive(Default)]
struct Found {
    requests: [u64; 2],
    sends: [u64; 2],
    unanswered: [u64; 2],
    rows: [BTreeMap<u64, u64>; 2],
    longest: Vec<(u64, String)>,
    lost: Vec<String>,
    after: Vec<String>,
    bursts: Vec<String>,
    gaps: Vec<String>,
    kept: Vec<String>,
}

#[derive(Default)]
struct Links {
    down: BTreeSet<NodeId>,
    groups: Vec<Vec<Vec<NodeId>>>,
    cut: BTreeSet<(NodeId, NodeId)>,
    limited: BTreeSet<(NodeId, NodeId)>,
    /// How often each pair of servers could not reach each other, by the changes seen.
    broken: BTreeMap<(u64, u64), u64>,
}

fn node(server: u64) -> NodeId {
    NodeId::new(u32::try_from(server).expect("small"))
}

impl Links {
    fn reach(&self, a: u64, b: u64) -> bool {
        let (a, b) = (node(a), node(b));
        !self.down.contains(&a)
            && !self.down.contains(&b)
            && self.groups.iter().all(|groups| {
                groups
                    .iter()
                    .all(|group| group.contains(&a) == group.contains(&b))
            })
            && [(a, b), (b, a)]
                .iter()
                .all(|way| !self.cut.contains(way) && !self.limited.contains(way))
    }

    fn changed(&mut self) {
        for a in 1..=SERVERS {
            for b in 1..=SERVERS {
                if !self.reach(a, b) {
                    *self.broken.entry((a, b)).or_default() += 1;
                }
            }
        }
    }
}

fn found(seed: u64, report: &raft::Report) -> Found {
    let records: &[TraceRecord] = &report.records;
    // A time on the clock of one server's node, where the task counts its periods.
    let own = |server: u64, at: u64| {
        report
            .run
            .node_time(node(server), Instant::from_nanos(at))
            .expect("a node of the run")
            .as_nanos()
    };
    // What reached a node's task from a range: when, and whom it names, 0 for an outcome.
    let mut heard: BTreeMap<(u64, u64), Vec<(u64, u64)>> = BTreeMap::new();
    let mut told_by = BTreeMap::new();
    let node_of = |client: u64| (1..=SERVERS).find(|one| meta_client(ServerId(*one)) == client);
    let mut asked: BTreeMap<(u64, u64, u64), Asked> = BTreeMap::new();
    let mut on_the_way = BTreeMap::new();
    let mut leaders: [Option<(u64, u64)>; 2] = [None; 2];
    let mut links = Links::default();
    let mut stops: BTreeMap<u64, Vec<u64>> = BTreeMap::new();
    let mut leased: BTreeMap<u64, Vec<u64>> = BTreeMap::new();
    let mut end = 0;
    for record in records {
        let at = record.at.as_nanos();
        end = at;
        match &record.event {
            TraceEvent::MessageSent {
                id, to, payload, ..
            } => {
                if let Ok(sent) = RangedRequest::decode(payload.clone()) {
                    let (range, client, seq) =
                        (sent.range.get(), sent.request.client, sent.request.seq);
                    let Some(from) = node_of(client) else {
                        continue;
                    };
                    let Some(server) = (1..=SERVERS).find(|one| server_addr(*one) == *to) else {
                        continue;
                    };
                    let place = usize::try_from(range).expect("0 or 1");
                    let one = asked.entry((range, client, seq)).or_default();
                    one.node = from;
                    if let Command::MetaUpdate { descriptors } = &sent.request.command {
                        let descriptor =
                            RangeDescriptor::decode(descriptors[0].clone()).expect("a descriptor");
                        one.of = Some(descriptor.range.get());
                    }
                    one.sends.push((at, server));
                    match leaders[place] {
                        Some((leader, term)) if links.reach(from, leader) && server != leader => {
                            let cuts = links.broken.get(&(from, leader)).copied().unwrap_or(0);
                            let (first, count) = match one.row {
                                Some((t, c, first, count)) if (t, c) == (term, cuts) => {
                                    (first, count + 1)
                                }
                                _ => (at, 1),
                            };
                            one.row = Some((term, cuts, first, count));
                            if count > one.worst.0 {
                                let last = one.sends.len();
                                let took = last.saturating_sub(12);
                                let sends: Vec<_> = one.sends[took..]
                                    .iter()
                                    .map(|(at, to)| (at / MS, *to))
                                    .collect();
                                one.worst = (
                                    count,
                                    format!(
                                        "seed {seed} node {from} range {range} seq {seq}: {count} \
                                         sends from {} to {} ms past server {leader}, which leads \
                                         in term {term}: {sends:?}",
                                        first / MS,
                                        at / MS
                                    ),
                                );
                            }
                        }
                        _ => one.row = None,
                    }
                } else if let Ok(sent) = RangedResponse::decode(payload.clone())
                    && node_of(sent.response.client).is_some()
                {
                    let (range, client) = (sent.range.get(), sent.response.client);
                    match sent.response.reply {
                        Reply::Outcome(_) => {
                            on_the_way.insert(*id, (range, client, sent.response.seq));
                            told_by.insert(*id, (range, client, 0));
                        }
                        Reply::NotLeader {
                            leader: Some(leader),
                        } => {
                            told_by.insert(*id, (range, client, leader.0));
                        }
                        _ => {}
                    }
                }
            }
            TraceEvent::MessageDelivered { id, .. } => {
                if let Some((range, client, names)) = told_by.get(id) {
                    heard
                        .entry((*range, *client))
                        .or_default()
                        .push((at, *names));
                }
                if let Some(one) = on_the_way.get(id).and_then(|key| asked.get_mut(key)) {
                    one.answered.get_or_insert(at);
                }
            }
            TraceEvent::RaftLeader {
                server,
                range,
                term,
                ..
            } if *range < 2 => {
                let place = usize::try_from(*range).expect("0 or 1");
                if leaders[place].is_none_or(|(_, before)| before < *term) {
                    leaders[place] = Some((*server, *term));
                }
            }
            TraceEvent::RaftTerm {
                server,
                range,
                term,
                role,
                ..
            } if *range < 2 => {
                let place = usize::try_from(*range).expect("0 or 1");
                if leaders[place].is_some_and(|(leader, before)| {
                    leader == *server && (*term > before || *role != "leader")
                }) {
                    leaders[place] = None;
                }
            }
            TraceEvent::RaftQuorumLost { server, range, .. } if *range < 2 => {
                let place = usize::try_from(*range).expect("0 or 1");
                if leaders[place].is_some_and(|(leader, _)| leader == *server) {
                    leaders[place] = None;
                }
            }
            TraceEvent::NodeCrashed { node: gone } => {
                for server in 1..=SERVERS {
                    if node(server) == *gone {
                        stops.entry(server).or_default().push(at);
                        for leader in &mut leaders {
                            if leader.is_some_and(|(one, _)| one == server) {
                                *leader = None;
                            }
                        }
                    }
                }
                links.down.insert(*gone);
                links.changed();
            }
            TraceEvent::NodeRestarted { node } => {
                links.down.remove(node);
                links.changed();
            }
            TraceEvent::RaftServerFailed { server, .. }
            | TraceEvent::RaftRefused { server, .. } => {
                stops.entry(*server).or_default().push(at);
                for leader in &mut leaders {
                    if leader.is_some_and(|(one, _)| one == *server) {
                        *leader = None;
                    }
                }
            }
            TraceEvent::PartitionStarted { groups } => {
                links.groups.push(groups.clone());
                links.changed();
            }
            TraceEvent::PartitionHealed { groups } => {
                if let Some(place) = links.groups.iter().position(|one| one == groups) {
                    links.groups.remove(place);
                } else {
                    links.groups.clear();
                }
                links.changed();
            }
            TraceEvent::LinkBlocked { from, to } => {
                links.cut.insert((*from, *to));
                links.changed();
            }
            TraceEvent::LinkUnblocked { from, to } => {
                links.cut.remove(&(*from, *to));
                links.changed();
            }
            TraceEvent::LinkLimited { from, to, .. } => {
                links.limited.insert((*from, *to));
                links.changed();
            }
            TraceEvent::LinkUnlimited { from, to } => {
                links.limited.remove(&(*from, *to));
                links.changed();
            }
            TraceEvent::RangeIdsLeased { node: to, .. } if record.node == Some(node(*to)) => {
                leased.entry(*to).or_default().push(at);
            }
            _ => {}
        }
    }
    let mut out = Found::default();
    let firsts: Vec<((u64, u64), Option<u64>, u64)> = asked
        .iter()
        .map(|((range, client, _), one)| ((*range, *client), one.of, one.sends[0].0))
        .collect();
    for ((range, client, seq), one) in asked {
        let place = usize::try_from(range).expect("0 or 1");
        out.requests[place] += 1;
        out.sends[place] += u64::try_from(one.sends.len()).expect("small");
        out.unanswered[place] += u64::from(one.answered.is_none());
        *out.rows[place].entry(one.worst.0).or_default() += 1;
        if one.worst.0 >= 4 {
            out.longest.push(one.worst.clone());
        }
        let (first, last) = (one.sends[0].0, one.sends[one.sends.len() - 1].0);
        let told = |why: &str| {
            let sends: Vec<_> = one.sends.iter().map(|(at, to)| (at / MS, *to)).collect();
            format!(
                "seed {seed} node {} range {range} seq {seq} of {:?}: {why}; answered {:?}; sends \
                 {:?}",
                one.node,
                one.of,
                one.answered.map(|at| at as f64 / 1e6),
                &sends[sends.len().saturating_sub(12)..]
            )
        };
        let stop = stops
            .get(&one.node)
            .and_then(|stops| stops.iter().copied().find(|stop| *stop >= last))
            .unwrap_or(end);
        let until = one.answered.map_or(stop, |answered| answered.min(stop));
        let since = |from: u64, to: u64| own(one.node, to).saturating_sub(own(one.node, from));
        // A period and a half with no send, and the request still had no answer.
        if since(last, until) > 150 * MS {
            let newer = firsts.iter().any(|(whose, of, at)| {
                *whose == (range, client)
                    && *of == one.of
                    && *at > first
                    && since(last, *at) <= 101 * MS
            });
            let read_back = range == 0
                && leased.get(&one.node).is_some_and(|all| {
                    all.iter()
                        .any(|at| *at >= first && since(last, *at) <= 101 * MS)
                });
            if !newer && !read_back {
                out.lost
                    .push(told(&format!("no send up to {} ms", until / MS)));
            }
        }
        if let Some(answered) = one.answered
            && let Some((at, _)) = one
                .sends
                .iter()
                .find(|(at, _)| since(answered, *at) > 2 * MS)
        {
            out.after.push(told(&format!("sent at {} ms", at / MS)));
        }
        if let Some(three) = one
            .sends
            .windows(3)
            .find(|w| since(w[0].0, w[2].0) < 99 * MS)
        {
            out.bursts
                .push(told(&format!("three from {} ms", three[0].0 / MS)));
        }
        if let Some(two) = one
            .sends
            .windows(2)
            .find(|w| since(w[0].0, w[1].0) > 120 * MS)
        {
            out.gaps
                .push(told(&format!("none from {} ms", two[0].0 / MS)));
        }
        // Two ticks running that asked one server, with nothing between them that says it leads.
        let answers = heard.get(&(range, client)).map_or(&[][..], Vec::as_slice);
        if let Some(two) = one.sends.windows(2).find(|w| {
            w[0].1 == w[1].1
                && since(w[0].0, w[1].0) > 99 * MS
                && !answers.iter().any(|(at, names)| {
                    *at + MS >= w[0].0 && *at <= w[1].0 && (*names == 0 || *names == w[0].1)
                })
        }) {
            out.kept.push(told(&format!(
                "{} asked again from {} ms",
                two[0].1,
                two[0].0 / MS
            )));
        }
    }
    out
}

fn print(family: &str, run: impl Fn(u64) -> raft::Report + Sync + Send) -> bool {
    let all = sweep(ananke_sim::seeds(), |nth| {
        found(FROM + nth, &run(FROM + nth))
    });
    for (place, what) in ["refills", "updates"].into_iter().enumerate() {
        let mut rows: BTreeMap<u64, u64> = BTreeMap::new();
        for one in &all {
            for (row, count) in &one.rows[place] {
                *rows.entry(*row).or_default() += count;
            }
        }
        println!(
            "R3 {family} {what}: {} requests, {} sends, {} never answered; the longest row of \
             sends past a leader that stands and can be reached, by its length: {rows:?}",
            all.iter().map(|one| one.requests[place]).sum::<u64>(),
            all.iter().map(|one| one.sends[place]).sum::<u64>(),
            all.iter().map(|one| one.unanswered[place]).sum::<u64>(),
        );
    }
    let mut longest: Vec<&(u64, String)> = all.iter().flat_map(|one| &one.longest).collect();
    longest.sort_by_key(|(count, _)| std::cmp::Reverse(*count));
    for (_, one) in longest.iter().take(15) {
        println!("R3 {family} ROW: {one}");
    }
    let mut clean = true;
    for (what, of) in [
        (
            "LOST",
            (|one: &Found| &one.lost) as fn(&Found) -> &Vec<String>,
        ),
        ("AFTER", |one| &one.after),
        ("BURST", |one| &one.bursts),
        ("KEPT", |one| &one.kept),
        ("GAP", |one| &one.gaps),
    ] {
        let these: Vec<&String> = all.iter().flat_map(of).collect();
        println!("R3 {family} {what}: {}", these.len());
        for one in these.iter().take(12) {
            println!("R3 {family} {what}: {one}");
        }
        clean &= these.is_empty() || what == "GAP";
    }
    clean
}

fn on_the_node(seed: u64, variants: RangeVariants) -> raft::Report {
    raft::run_on_the_node(seed, Variants::default(), NodeVariants::correct(), variants)
}

fn sharded(seed: u64, variants: RangeVariants) -> raft::Report {
    shard::run_of(seed, Variants::default(), NodeVariants::correct(), variants).checked
}

fn old() -> RangeVariants {
    RangeVariants::of(&[
        RangeVariant::MetaHintOutlivesItsLeader,
        RangeVariant::RefillTurnMovesTwice,
        RangeVariant::AppliedCopyDropped,
    ])
}

#[test]
fn r3_shard() {
    assert!(print("shard", |seed| sharded(
        seed,
        RangeVariants::correct()
    )));
}

#[test]
fn r3_node() {
    assert!(print("node", |seed| on_the_node(
        seed,
        RangeVariants::correct()
    )));
}

#[test]
fn r3_shard_before() {
    print("shard before", |seed| sharded(seed, old()));
}

#[test]
fn r3_node_before() {
    print("node before", |seed| on_the_node(seed, old()));
}

/// Everything about range 0 at one node between two times, and every grant to it anywhere.
fn why(family: &str, seed: u64, report: &raft::Report, server: u64, from: u64, to: u64) {
    let mine = format!("server: {server},");
    for record in &report.records {
        let at = record.at.as_nanos() / MS;
        let text = format!("{:?}", record.event);
        let grant =
            text.starts_with("RangeIdsLeased") && text.contains(&format!("node: {server},"));
        let about = text.starts_with("Raft") && text.contains("range: 0,") && text.contains(&mine);
        let kind = text.split([' ', '{']).next().unwrap_or_default();
        let noise = [
            "RaftAppend",
            "RaftCommit",
            "RaftVote",
            "RaftRead",
            "RaftApply",
            "RaftReadsOutstanding",
            "RaftReadsConfirmable",
            "RaftLeaseRevoked",
        ];
        if grant || (about && (from..to).contains(&at) && !noise.contains(&kind)) {
            println!(
                "R3 WHY {family} {seed}: {at} ms node {:?} {}",
                record.node,
                &text[..text.len().min(300)]
            );
        }
        if let TraceEvent::MessageSent { payload, .. } = &record.event
            && let Ok(sent) = RangedRequest::decode(payload.clone())
            && sent.request.client == meta_client(ServerId(server))
            && let Command::Refill { run, .. } = sent.request.command
        {
            println!(
                "R3 WHY {family} {seed}: {at} ms refill seq {} of run {run}",
                sent.request.seq
            );
        }
    }
}

#[test]
fn r3_why_node() {
    why(
        "node",
        300_110,
        &on_the_node(300_110, RangeVariants::correct()),
        3,
        11_000,
        17_600,
    );
}

#[test]
fn r3_why_shard() {
    why(
        "shard",
        300_704,
        &sharded(300_704, RangeVariants::correct()),
        2,
        5_000,
        8_000,
    );
}
