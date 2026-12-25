//! Never committed: why runs with servers that stand still and slow disks fail a check.
use std::collections::BTreeMap;
use std::sync::atomic::Ordering;
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::sim::chaos::{self, LEAVE, Leave};
use ananke_env::{Instant, TraceEvent};
use ananke_raft::core::{Variant, Variants};
use ananke_raft::message::Message;
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_shard::variant::{NodeVariant, NodeVariants};
use ananke_sim::raft::{Cluster, RESETS, STOOD, messages_of, stood_still};
use ananke_sim::{lease, membership, raft, seeds, shard, sweep};

#[derive(Clone, Copy)]
enum Kind {
    OneGroup,
    Node,
    Sharded,
    Members(Cluster),
}

enum Ran {
    Raft(raft::Report),
    Shard(shard::Report),
    Members(membership::Report),
}

struct Run {
    ran: Ran,
    verdict: Result<(), String>,
    asked: Vec<(usize, u32, Instant)>,
}

impl Run {
    fn records(&self) -> &[TraceRecord] {
        match &self.ran {
            Ran::Raft(run) => &run.records,
            Ran::Shard(run) => run.records(),
            Ran::Members(run) => &run.records,
        }
    }
    fn raft(&self) -> Option<(&raft::Report, bool)> {
        match &self.ran {
            Ran::Raft(run) => Some((run, false)),
            Ran::Shard(run) => Some((&run.checked, true)),
            Ran::Members(_) => None,
        }
    }
    fn heal(&self) -> Instant {
        match &self.ran {
            Ran::Raft(run) => run.last_heal,
            Ran::Shard(run) => run.checked.last_heal,
            Ran::Members(run) => run.last_heal,
        }
    }
    fn drifts(&self) -> Vec<i64> {
        match &self.ran {
            Ran::Raft(run) => run.schedule.drifts.to_vec(),
            Ran::Shard(run) => run.checked.schedule.drifts.to_vec(),
            Ran::Members(run) => run.schedule.drifts.to_vec(),
        }
    }
}

fn stand(spans: BTreeMap<u64, Vec<(Instant, Instant)>>) {
    STOOD.with(|stood| *stood.borrow_mut() = spans);
}

fn go(kind: Kind, seed: u64, variants: Variants, leave: Leave) -> Run {
    LEAVE.with(|it| it.set(leave));
    stand(BTreeMap::new());
    membership::ASKED.with(|asked| asked.borrow_mut().clear());
    let (node, range) = (NodeVariants::correct(), RangeVariants::correct());
    let ran = match kind {
        Kind::OneGroup => Ran::Raft(raft::run(seed, variants)),
        Kind::Node => Ran::Raft(raft::run_on_the_node(seed, variants, node, range)),
        Kind::Sharded => Ran::Shard(shard::run_of(seed, variants, node, range)),
        Kind::Members(cluster) => Ran::Members(membership::run_on(cluster, seed, variants)),
    };
    LEAVE.with(|it| it.set(Leave::default()));
    let verdict = match &ran {
        Ran::Raft(run) => run.check(),
        Ran::Shard(run) => run.check(),
        Ran::Members(run) => run.check(),
    };
    let asked = membership::ASKED.with(|asked| asked.borrow().clone());
    Run { ran, verdict, asked }
}

fn kind_of(why: &str) -> &'static str {
    for (word, kind) in [
        ("pre-vote: ", "prevote"),
        ("timers: ", "timers"),
        ("liveness: ", "liveness"),
        ("never completed", "change"),
        ("availability: ", "availability"),
    ] {
        if why.contains(word) {
            return kind;
        }
    }
    "OTHER"
}

fn short(run: &Run) -> String {
    match &run.verdict {
        Ok(()) => "ok".to_owned(),
        Err(why) if kind_of(why) == "OTHER" => format!("OTHER({why:.200})"),
        Err(why) => kind_of(why).to_owned(),
    }
}

/// When each server's process stood still, and when an operation of its slow disk was under way.
fn standing(records: &[TraceRecord], pauses: bool, disks: bool) -> BTreeMap<u64, Vec<(Instant, Instant)>> {
    let mut open: BTreeMap<u64, Instant> = BTreeMap::new();
    let mut spans: BTreeMap<u64, Vec<(Instant, Instant)>> = BTreeMap::new();
    for record in records {
        match &record.event {
            TraceEvent::NodePaused { node } if pauses => {
                open.insert(u64::from(node.get()), record.at);
            }
            TraceEvent::NodeResumed { node } if pauses => {
                let server = u64::from(node.get());
                if let Some(from) = open.remove(&server) {
                    spans.entry(server).or_default().push((from, record.at));
                }
            }
            TraceEvent::DiskDelaySet { node, min, max } if disks && *max == Duration::from_secs(9999) => {
                spans.entry(u64::from(node.get())).or_default().push((record.at, record.at + *min));
            }
            _ => {}
        }
    }
    let end = records.last().map_or(Instant::ZERO, |last| last.at);
    for (server, from) in open {
        spans.entry(server).or_default().push((from, end));
    }
    for of in spans.values_mut() {
        of.sort();
        let mut merged: Vec<(Instant, Instant)> = Vec::new();
        for &(from, until) in of.iter() {
            match merged.last_mut() {
                Some(last) if from <= last.1 => last.1 = last.1.max(until),
                _ => merged.push((from, until)),
            }
        }
        *of = merged;
    }
    spans
}

fn ms(of: Duration) -> f64 {
    of.as_secs_f64() * 1000.0
}

/// Whether `message` can raise its receiver's term to `term`.
fn raises(message: &Message, term: u64) -> bool {
    message.term() >= term
        || matches!(message, Message::PreVoteResponse { .. } | Message::TimeoutNow { .. })
            && message.term() + 1 >= term
}

/// The messages of `range` delivered to `server` until `until` that can have raised its term to
/// `term`: when the last one came, what it is, and how many came after `from`.
fn carrier(records: &[TraceRecord], server: u64, range: u64, term: u64, from: Instant, until: Instant) -> (Option<(Instant, String)>, usize) {
    let mut payloads = BTreeMap::new();
    let (mut last, mut inside) = (None, 0);
    for record in records.iter().take_while(|record| record.at <= until) {
        match &record.event {
            TraceEvent::MessageSent { id, payload, .. } => {
                payloads.insert(*id, payload.clone());
            }
            TraceEvent::MessageDelivered { id, .. } if record.node.map(|node| u64::from(node.get())) == Some(server) => {
                let Some(payload) = payloads.get(id) else { continue };
                for (of, message) in messages_of(payload) {
                    if of == range && raises(&message, term) {
                        last = Some((record.at, format!("{message:?}").chars().take(60).collect()));
                        inside += usize::from(record.at > from);
                    }
                }
            }
            _ => {}
        }
    }
    (last, inside)
}

/// One failure of a run, by its kind: whether its rule explains it, and what the rule read.
type Told = (&'static str, bool, String);

/// Every failure of the four kinds in `run`, not the first alone, each by its rule.
fn rules(kind: Kind, seed: u64, variants: Variants, run: &Run) -> Vec<Told> {
    let mut told: Vec<Told> = Vec::new();
    let records = run.records();
    let both = standing(records, true, true);
    let paused = standing(records, true, false);
    if let Some((report, sharded)) = run.raft() {
        // Pre-vote: every change of term decided in the window comes from a message that had
        // reached the server when the window began, and the server stood still from then until
        // it read it.
        for (server, range, from, until, _, changes) in report.causes_terms() {
            stand(both.clone());
            for change in &changes {
                let TraceEvent::RaftTerm { term, role, .. } = change.event else { continue };
                let Some(received) = change.received() else {
                    told.push(("prevote", false, format!("s{server} r{range} term {term} {role} at {:?} from no message, cut off {from:?}..{until:?}", change.decided)));
                    continue;
                };
                if received <= from {
                    continue;
                }
                let (last, inside) = carrier(records, server, range, term, from, received);
                let Some((came, what)) = last else {
                    told.push(("prevote", false, format!("s{server} r{range} term {term} {role} at {:?}: no message found", change.decided)));
                    continue;
                };
                let awake = received.duration_since(came).saturating_sub(stood_still(server, came, received));
                stand(paused.clone());
                let by_pauses = received.duration_since(came).saturating_sub(stood_still(server, came, received));
                stand(both.clone());
                let good = came <= from && inside == 0 && awake <= Duration::from_millis(1);
                // The same failure with that one pause taken out.
                let pause = paused.get(&server).and_then(|of| of.iter().find(|(begins, ends)| *begins <= received && received <= *ends + Duration::from_millis(1)).copied());
                let without = pause.map_or("no pause".to_owned(), |(begins, _)| {
                    let other = go(kind, seed, variants, Leave { one: begins.as_nanos(), ..Leave::default() });
                    let again = other.raft().is_some_and(|(report, _)| report.causes_terms().iter().any(|it| it.0 == server && it.2 == from));
                    if again { "STILL THERE".to_owned() } else { format!("gone, run {}", short(&other)) }
                });
                stand(both.clone());
                told.push(("prevote", good, format!(
                    "s{server} r{range} term {term} {role} cut off {from:?}..{until:?}; {what} came {:.3} ms before, read {:.3} ms after, awake {:.3} ms (by pauses {:.3}), {inside} came inside; pause {:?}; without it: {without}",
                    ms(from.as_nanos().saturating_sub(came.as_nanos()).pipe()), ms(received.duration_since(from)), ms(awake), ms(by_pauses), pause.map(|(a, b)| (a, b))
                )));
            }
            if changes.is_empty() {
                told.push(("prevote", false, format!("s{server} r{range}: no change of term in {from:?}..{until:?}")));
            }
        }
        // Timers: the check itself, its bound longer by the time that the server stood still
        // since the clock's last reset, and by no more.
        stand(BTreeMap::new());
        RESETS.with(|resets| resets.borrow_mut().clear());
        let gaps = report.causes_gaps();
        let mut resets = RESETS.with(|resets| resets.borrow().clone());
        resets.sort_by_key(|(_, at)| *at);
        stand(paused.clone());
        let by_pauses = report.causes_gaps();
        stand(both.clone());
        let left = report.causes_gaps();
        let asked = report.causes_rest(sharded).iter().any(|why| kind_of(why) == "timers");
        stand(BTreeMap::new());
        let asked = asked || report.causes_rest(sharded).iter().any(|why| kind_of(why) == "timers");
        stand(both.clone());
        for (gap, bound) in gaps.iter().filter(|_| asked) {
            let same = |other: &(raft::TimerGap, Duration)| (other.0.server, other.0.range, other.0.since) == (gap.server, gap.range, gap.since);
            let open = left.iter().any(same);
            let end = resets.iter().find(|(replica, at)| *replica == (gap.range, gap.server) && *at > gap.since).map(|(_, at)| *at);
            let (excess, stood) = end.map_or((0.0, 0.0), |end| {
                (ms(end.duration_since(gap.since).saturating_sub(*bound)), ms(stood_still(gap.server, gap.since, end)))
            });
            told.push(("timers", !open, format!(
                "s{} r{} since {:?} until {end:?}: {excess:.3} ms over the bound of {:.3}, stood {stood:.3}, by pauses alone {}",
                gap.server, gap.range, gap.since, ms(*bound), if by_pauses.iter().any(same) { "OPEN" } else { "explained" }
            )));
        }
        stand(BTreeMap::new());
        // Liveness: the same run up to the last heal, and no pause and no slow disk after it.
        let late = |report: &raft::Report| report.causes_rest(sharded).into_iter().find(|why| kind_of(why) == "liveness");
        if let Some(why) = late(report) {
            let heal = run.heal();
            let calm = go(kind, seed, variants, Leave { after: heal.as_nanos(), ..Leave::default() });
            let (again, _) = calm.raft().expect("the same kind of run");
            let same = again.last_heal == heal;
            let after = late(again);
            stand(both.clone());
            let end = records.last().map_or(heal, |last| last.at);
            let stood: Vec<String> = (1..=3).map(|server| format!("{:.0}", ms(stood_still(server, heal, end)))).collect();
            stand(BTreeMap::new());
            told.push(("liveness", same && after.is_none(), format!(
                "{why}; the run ends {end:?}; stood still after the heal {} ms; calm from the heal on (same heal: {same}): {}, run {}",
                stood.join("/"), after.unwrap_or_else(|| "in time".to_owned()), short(&calm)
            )));
        }
    }
    if let (Ran::Members(_), Kind::Members(_), Err(why)) = (&run.ran, kind, &run.verdict)
        && kind_of(why) == "change"
    {
        let which = usize::from(why.contains("back to"));
        let last = run.asked.iter().filter(|(of, _, _)| *of == which).last().map_or(Instant::ZERO, |ask| ask.2);
        let calm = go(kind, seed, variants, Leave { after: last.as_nanos(), ..Leave::default() });
        membership::ATTEMPTS_NOW.with(|now| now.set(16));
        let more = go(kind, seed, variants, Leave::default());
        membership::ATTEMPTS_NOW.with(|now| now.set(4));
        let asks: Vec<String> = more.asked.iter().map(|(of, n, at)| format!("{of}.{n}@{at:?}")).collect();
        let done = calm.verdict.as_ref().err().is_none_or(|it| it != why);
        told.push(("change", done, format!(
            "{why}; last asked at {last:?}; calm from then on: {}; asked up to 16 times under the same draws: {} ({})",
            short(&calm), short(&more), asks.join(" ")
        )));
    }
    told
}

trait Pipe {
    fn pipe(self) -> Duration;
}
impl Pipe for u64 {
    fn pipe(self) -> Duration {
        Duration::from_nanos(self)
    }
}

/// What the checks behind the first failure say, and those that no run's own verdict asks.
fn hidden(run: &Run) -> Vec<String> {
    stand(BTreeMap::new());
    let records = run.records();
    let mut out: Vec<String> = Vec::new();
    if let Some((report, sharded)) = run.raft() {
        out.extend(report.causes_rest(sharded).into_iter().filter(|why| kind_of(why) == "OTHER"));
    }
    let folds = ananke_shard::invariants::folded_for_moves(records);
    if records.iter().any(|r| matches!(r.event, TraceEvent::RangeCreated { .. })) {
        out.extend(folds.verdicts().into_iter().filter_map(|(fold, verdict)| verdict.err().map(|why| format!("check {}: {why}", fold.check()))));
        out.extend(folds.ended().err());
    }
    let mut thirteen = ananke_raft::invariants::Checker::for_membership(3, 10);
    thirteen.extend(ananke_sim::traced(records));
    out.extend(thirteen.incoming_voters().err().map(|why| format!("{why}")));
    out.extend(ananke_raft::invariants::settled_once(ananke_sim::traced(records)).err().map(|why| format!("{why}")));
    out.extend(ananke_raft::invariants::no_vote_after_a_loss(ananke_sim::traced(records)).err().map(|why| format!("{why}")));
    out.extend(lease::promises(records, &run.drifts()).err());
    out
}

fn late((servers, longest, gap): (u64, u64, u64)) {
    chaos::SERVERS.store(servers, Ordering::Relaxed);
    chaos::LONGEST.store(longest, Ordering::Relaxed);
    chaos::GAP.store(gap, Ordering::Relaxed);
}

/// Every failing run of a sweep: what fails, each by its rule, and the same seed without pauses,
/// without slow disks, and without both.
fn causes(name: &str, kind: Kind, draws: (u64, u64, u64), from: u64, count: u64, variants: Variants) {
    late(draws);
    let runs = sweep(count, |step| {
        let seed = from + step;
        let run = go(kind, seed, variants, Leave::default());
        let why = run.verdict.clone().err()?;
        let told = rules(kind, seed, variants, &run);
        let hidden = hidden(&run);
        let other = |pauses, slow| short(&go(kind, seed, variants, Leave { pauses, slow, ..Leave::default() }));
        Some((seed, why, told, hidden, other(true, true), other(false, true), other(true, false)))
    });
    let mut kinds: BTreeMap<(&str, bool), Vec<u64>> = BTreeMap::new();
    for (seed, why, told, hidden, still, pauses, disks) in runs.iter().flatten() {
        let first = kind_of(why);
        let mine: Vec<&Told> = told.iter().filter(|it| it.0 == first).collect();
        let good = !mine.is_empty() && mine.iter().all(|it| it.1);
        kinds.entry((first, good)).or_default().push(*seed);
        println!("RUN|{name}|{seed}|{first}|{}|still {still}|pauses only {pauses}|disks only {disks}|{why:.260}", if good { "explained" } else { "OPEN" });
        for (of, good, what) in told {
            println!("RULE|{name}|{seed}|{of}|{}|{what}", if *good { "explained" } else { "OPEN" });
        }
        for what in hidden {
            println!("HIDDEN|{name}|{seed}|{:.400}", what.replace('\n', " "));
        }
    }
    println!("SWEEP|{name}|{count} runs|{} fail", runs.iter().flatten().count());
    for ((kind, good), seeds) in kinds {
        println!("KIND|{name}|{kind}|{}|{}|{seeds:?}", if good { "explained" } else { "OPEN" }, seeds.len());
    }
}

const LATE: (u64, u64, u64) = (3, 130, 700);
const OFTEN: (u64, u64, u64) = (3, 60, 200);
const LONG: (u64, u64, u64) = (3, 400, 1500);
const CHANGE: (u64, u64, u64) = (5, 130, 500);

fn right() -> Variants {
    Variants::correct()
}

/// The first seeds that the last agent's logs name, to see that the rules work.
#[test]
fn first_look() {
    causes("late members node", Kind::Members(Cluster::Node), CHANGE, 969, 1, right());
    causes("far members", Kind::Members(Cluster::OneGroup), CHANGE, 1705, 1, right());
    for seed in [285, 640, 755] {
        causes("late node", Kind::Node, LATE, seed, 1, right());
    }
    causes("long node", Kind::Node, LONG, 0, 30, right());
    causes("long one group", Kind::OneGroup, LONG, 0, 60, right());
    for seed in [5916, 7877, 13225] {
        causes("sharded", Kind::Sharded, LATE, seed, 1, right());
    }
}

#[test]
fn a_nodes() {
    causes("late members node", Kind::Members(Cluster::Node), CHANGE, 0, seeds(), right());
    causes("late node", Kind::Node, LATE, 0, seeds(), right());
    causes("long node", Kind::Node, LONG, 0, seeds() / 2, right());
    causes("long one group", Kind::OneGroup, LONG, 0, seeds() / 2, right());
}

#[test]
fn b_far_members() {
    causes("far members", Kind::Members(Cluster::OneGroup), CHANGE, 0, seeds() * 12, right());
}

#[test]
fn c_far_one_group() {
    causes("far one group", Kind::OneGroup, LATE, 0, seeds() * 12, right());
}

#[test]
fn d_sharded_0() {
    causes("sharded 0", Kind::Sharded, LATE, 0, seeds() * 5, right());
}

#[test]
fn d_sharded_1() {
    causes("sharded 5000", Kind::Sharded, LATE, 5_000, seeds() * 5, right());
}

#[test]
fn d_sharded_2() {
    causes("sharded 10000", Kind::Sharded, LATE, 10_000, seeds() * 5, right());
}

#[test]
fn d_sharded_3() {
    causes("sharded 15000", Kind::Sharded, LATE, 15_000, seeds() * 5, right());
}

#[test]
fn d_sharded_4() {
    causes("sharded 20000", Kind::Sharded, LATE, 20_000, seeds() * 5, right());
}

#[test]
fn e_often_node() {
    causes("often node", Kind::Node, OFTEN, 0, seeds() * 13 / 2, right());
}

/// Whether the rules can say no: bugs that each kind's check is there for, under the same draws.
#[test]
fn p_plants() {
    let some = seeds() / 5;
    causes("plant timers node", Kind::Node, LONG, 0, some, Variants::from(Variant::ResetTimerOnAnyRpc));
    causes("plant timers one group", Kind::OneGroup, LONG, 0, some, Variants::from(Variant::ResetTimerOnAnyRpc));
    causes("plant prevote one group", Kind::OneGroup, LATE, 0, some, Variants::from(Variant::NoPreVote));
    causes("plant prevote node", Kind::Node, LATE, 0, some, Variants::from(Variant::NoPreVote));
    causes("plant silent node", Kind::Node, LATE, 0, some, Variants::from(Variant::SilentServerKeepsItsLeader));
    causes("plant left out members", Kind::Members(Cluster::OneGroup), CHANGE, 0, some, Variants::from(Variant::LeftOutNeverStands));
}

/// Every record of a run but the simulator's own, one a line.
fn story(name: &str, kind: Kind, draws: (u64, u64, u64), seed: u64, variants: Variants, leave: Leave, messages: bool) {
    late(draws);
    let run = go(kind, seed, variants, leave);
    println!("STORY|{name}|{seed}|{:?}|asked {:?}", run.verdict, run.asked);
    let mut payloads = BTreeMap::new();
    for record in run.records() {
        let node = record.node.map_or(0, |node| node.get());
        let text = match &record.event {
            TraceEvent::MessageSent { id, payload, .. } => {
                payloads.insert(*id, payload.clone());
                continue;
            }
            TraceEvent::MessageDelivered { id, from, .. } => {
                let Some(payload) = payloads.get(id).filter(|_| messages) else { continue };
                let all: Vec<String> = messages_of(payload).into_iter().map(|(range, message)| format!("r{range} {:.110}", format!("{message:?}"))).collect();
                if all.is_empty() {
                    continue;
                }
                format!("GOT {from} {}", all.join(" ## "))
            }
            event => format!("{event:?}"),
        };
        if ["Raft", "Range", "Node", "Partition", "Disk", "GOT", "Placeholder"].iter().any(|word| text.starts_with(word)) {
            println!("T|{name}{seed}|{:.3}|{:.3}|{node}|{:.700}", record.at.as_nanos() as f64 / 1e6, record.decided.as_nanos() as f64 / 1e6, text.replace('\n', " "));
        }
    }
}

#[test]
fn s_stories() {
    story("members", Kind::Members(Cluster::Node), CHANGE, 969, right(), Leave::default(), true);
    for seed in [24, 38, 281] {
        story("long", Kind::Node, LONG, seed, right(), Leave::default(), false);
        story("lot", Kind::Node, LONG, seed, Variants::from(Variant::LateTicksAfterMessages), Leave::default(), false);
    }
}

/// The membership sweep on the node with the rules of some parts taken out again.
fn part(off: &[&str]) {
    late(CHANGE);
    let (mut v, mut n, mut r) = (Variants::correct(), NodeVariants::correct(), RangeVariants::correct());
    for one in off {
        match *one {
            "209" => r = r.with(RangeVariant::MetaHintOutlivesItsLeader).with(RangeVariant::RefillTurnMovesTwice),
            "210" => r = r.with(RangeVariant::AppliedCopyDropped),
            "211" => r = r.with(RangeVariant::LeaseAnswersACollector).with(RangeVariant::ReturnsBelowRemoval).with(RangeVariant::ReturnsInTheStreamsTerm),
            "212" => {
                v = v.with(Variant::ReseededCountsAtOnce);
                n = n.with(NodeVariant::UnfinishedReseedOpened);
            }
            "213" => v = v.with(Variant::LeftOutNeverStands).with(Variant::SilentServerKeepsItsLeader).with(Variant::DeposedLeaderStandsAtOnce),
            "214" => r = r.with(RangeVariant::SplitIgnoresHeldRightHalf),
            "215a" => v = v.with(Variant::LeaseOutlivesHandOver).with(Variant::HandOverMarkKept).with(Variant::PromiseForgottenAtStart).with(Variant::PromiseForgottenAtAnswer),
            "215b" => v = v.with(Variant::LateTicksAfterMessages).with(Variant::AnswerToAnEarlierTermCounts),
            "217" => n = n.with(NodeVariant::SweepReadsTheRecordFirst),
            "220" => n = n.with(NodeVariant::JobsRunInsideTheSwitch),
            _ => unreachable!(),
        }
    }
    let runs = sweep(seeds(), |seed| (seed, membership::run_on_node(Cluster::Node, seed, v, n, r).check().err()));
    let of = |kind: &str| -> Vec<u64> { runs.iter().filter(|run| run.1.as_ref().is_some_and(|why| kind_of(why) == kind)).map(|run| run.0).collect() };
    println!("PART|without {off:?}|969: {:?}|never completed {:?}|other {} {:?}", runs.get(969).map(|run| &run.1), of("change"),
        runs.iter().filter(|run| run.1.is_some()).count() - of("change").len(), runs.iter().find(|run| run.1.as_ref().is_some_and(|why| kind_of(why) != "change")));
}

#[test]
fn x_none() {
    part(&[]);
}
#[test]
fn x_212() {
    part(&["212"]);
}
#[test]
fn x_213() {
    part(&["213"]);
}
#[test]
fn x_215() {
    part(&["215a"]);
    part(&["215b"]);
}
#[test]
fn x_rest() {
    part(&["209", "210", "211", "214", "217", "220"]);
}
#[test]
fn x_all() {
    part(&["209", "210", "211", "212", "213", "214", "215a", "215b", "217", "220"]);
}

#[test]
fn t_open() {
    story("sharded", Kind::Sharded, LATE, 7877, right(), Leave::default(), true);
    story("group", Kind::OneGroup, LONG, 21, right(), Leave::default(), true);
    story("calm", Kind::OneGroup, LONG, 21, right(), Leave { after: 11_710_000_000, ..Leave::default() }, true);
}

/// When each replica was held for an install: from its mark to its switch, its release or its
/// node's crash.
fn held(records: &[TraceRecord], marks: &[(u64, u64, &'static str, Instant)]) -> BTreeMap<(u64, u64), Vec<(Instant, Instant, &'static str)>> {
    let mut out: BTreeMap<(u64, u64), Vec<(Instant, Instant, &'static str)>> = BTreeMap::new();
    for &(server, range, what, from) in marks {
        if what != "held" {
            continue;
        }
        let end = records.iter().filter(|r| r.at >= from).find_map(|r| match r.event {
            TraceEvent::RaftRecovered { server: s, range: g, .. } if (s, g) == (server, range) => Some((r.at, "switch")),
            TraceEvent::RaftSnapshotReleased { server: s, range: g } if (s, g) == (server, range) => Some((r.at, "release")),
            TraceEvent::NodeCrashed { node } if u64::from(node.get()) == server => Some((r.at, "crash")),
            _ => None,
        });
        let (until, how) = end.unwrap_or((records.last().map_or(from, |r| r.at), "end"));
        out.entry((range, server)).or_default().push((from, until, how));
    }
    out
}

fn hold(of: &BTreeMap<(u64, u64), Vec<(Instant, Instant, &'static str)>>) {
    raft::HELD.with(|it| *it.borrow_mut() = of.iter().map(|(k, v)| (*k, v.iter().map(|x| (x.0, x.1)).collect())).collect());
}

/// Seed 7877 with the marks of its holds, and the timer check that knows of pauses, of holds, and
/// of both.
#[test]
fn m_7877() {
    late(LATE);
    chaos::MARKS.with(|marks| marks.borrow_mut().clear());
    let run = go(Kind::Sharded, 7877, right(), Leave::default());
    let marks = chaos::MARKS.with(|marks| marks.borrow().clone());
    for (server, range, what, at) in &marks {
        if *server == 2 && (7.6e9..9.9e9).contains(&(at.as_nanos() as f64)) {
            println!("MARK|s{server} r{range}|{what}|{at:?}");
        }
    }
    let records = run.records();
    let holds = held(records, &marks);
    println!("HOLDS|s2 r35|{:?}", holds.get(&(35, 2)));
    let (report, _) = run.raft().expect("a raft run");
    for (name, pauses, known) in [("as it is", false, false), ("pauses", true, false), ("holds", false, true), ("both", true, true)] {
        stand(if pauses { standing(records, true, false) } else { BTreeMap::new() });
        hold(&if known { holds.clone() } else { BTreeMap::new() });
        println!("CHECK|{name}|{:?}", report.timers_fire_trial());
    }
    stand(BTreeMap::new());
    hold(&BTreeMap::new());
}

/// The sharded sweep with no server that stands still: the holds of installs that a crash cut, how
/// long the check's clock had run at the crash, and what the check says.
#[test]
fn m_natural() {
    late((0, 0, 0));
    for from in [0, 5_000] {
        let runs = sweep(seeds() * 5, |step| {
            let seed = from + step;
            chaos::MARKS.with(|marks| marks.borrow_mut().clear());
            let run = go(Kind::Sharded, seed, right(), Leave::default());
            let marks = chaos::MARKS.with(|marks| marks.borrow().clone());
            let holds = held(run.records(), &marks);
            let (report, _) = run.raft().expect("a raft run");
            RESETS.with(|resets| resets.borrow_mut().clear());
            let verdict = report.timers_fire_trial();
            let resets = RESETS.with(|resets| resets.borrow().clone());
            let mut cut = Vec::new();
            let mut all = 0;
            for (&replica, of) in &holds {
                for &(since, until, how) in of {
                    all += 1;
                    if how == "crash" || how == "end" {
                        let last = resets.iter().filter(|(of, at)| *of == replica && *at < until).map(|x| x.1).max().unwrap_or(since);
                        cut.push((ms(until.duration_since(last)), ms(until.duration_since(since)), how, replica, seed));
                    }
                }
            }
            (seed, verdict, all, cut)
        });
        let mut cut: Vec<_> = runs.iter().flat_map(|run| run.3.clone()).collect();
        cut.sort_by(|a, b| b.0.total_cmp(&a.0));
        for run in runs.iter().filter(|run| run.1.is_err()) {
            println!("NATFAIL|{}|{:?}", run.0, run.1);
        }
        println!("NATURAL|from {from}|{} runs|{} holds, {} cut by a crash or the end|longest silence at the cut, ms (silence, held, how, (range, server), seed): {:?}",
            runs.len(), runs.iter().map(|run| run.2).sum::<usize>(), cut.len(), &cut[..cut.len().min(6)]);
    }
}

/// The stories of the runs that the rules left open.
#[test]
fn m_open() {
    for seed in [4457, 5521, 6037, 8024, 8077, 8632, 9076] {
        story("far", Kind::Members(Cluster::OneGroup), CHANGE, seed, right(), Leave::default(), false);
        late(CHANGE);
        let run = go(Kind::Members(Cluster::OneGroup), seed, right(), Leave::default());
        let last = run.asked.iter().filter(|(of, _, _)| *of == 0).last().map_or(Instant::ZERO, |ask| ask.2);
        story("calm", Kind::Members(Cluster::OneGroup), CHANGE, seed, right(), Leave { after: last.as_nanos(), ..Leave::default() }, false);
    }
    story("sharded", Kind::Sharded, LATE, 24_547, right(), Leave::default(), true);
}

/// Seed 17409, whose check no rule covers: every record but the simulator's own, as it is, and with
/// no pause and no slow disk from its last heal on.
#[test]
fn m_17409() {
    late(LATE);
    let run = go(Kind::Sharded, 17_409, right(), Leave::default());
    println!("HEAL|{:?}|ends {:?}", run.heal(), run.records().last().map(|r| r.at));
    let heal = run.heal();
    for (name, leave) in [("asis", Leave::default()), ("calm", Leave { after: heal.as_nanos(), ..Leave::default() })] {
        let run = go(Kind::Sharded, 17_409, right(), leave);
        println!("STORY|{name}|17409|{:?}", run.verdict);
        for record in run.records() {
            let node = record.node.map_or(0, |node| node.get());
            let text = format!("{:?}", record.event);
            if ["Message", "Fs", "Net", "Task", "Wal", "Flush", "Compaction", "Disk", "Table", "Memtable"].iter().any(|word| text.starts_with(word)) && !text.contains("9999s") {
                continue;
            }
            println!("T|{name}|{:.3}|{:.3}|{node}|{:.500}", record.at.as_nanos() as f64 / 1e6, record.decided.as_nanos() as f64 / 1e6, text.replace('\n', " "));
        }
        let mut payloads = BTreeMap::new();
        for record in run.records() {
            let node = record.node.map_or(0, |node| node.get());
            match &record.event {
                TraceEvent::MessageSent { id, payload, .. } => {
                    payloads.insert(*id, payload.clone());
                }
                TraceEvent::MessageDelivered { id, from, .. } if record.at.as_nanos() > 9_500_000_000 => {
                    let Some(payload) = payloads.get(id) else { continue };
                    for (range, message) in messages_of(payload) {
                        if range == 1 {
                            println!("G|{name}|{:.3}|{node}|{from}|{:.160}", record.at.as_nanos() as f64 / 1e6, format!("{message:?}").replace('\n', " "));
                        }
                    }
                }
                _ => {}
            }
        }
    }
}
