//! The rebalancer's task on three nodes and sixty ranges (`sim/balance.rs`; SHARD.md §7, Q29, Q31):
//! the leaders spread out from one node, whatever happens to range 0's leader or to another node
//! meanwhile, and then the cluster rests.
// D-256

use std::time::Duration;

use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_sim::balance::{Report, Shape, five, run};
use ananke_sim::{seeds, sweep, verdict};

/// How long after the rebalancers began, or after the last fault, the leaders are even. Measured on
/// 1,000 seeds of each shape, from there to the last new leader of a range: 4.0 s at most with
/// nothing in the way, which is 39 hand-overs at one in 100 ms, and 3.3 s at most in the other
/// shapes. The bound is half as long again as the longest.
const BOUND: Duration = Duration::from_secs(6);
/// How long a run goes on after that.
const REST: Duration = Duration::from_secs(1);

/// How many seeds each shape runs: a tenth of the tier, and at the gate all twenty. A run is one
/// schedule that its seed moves by milliseconds, and the night's thousand are those that the
/// bounds were measured on.
fn share() -> u64 {
    (seeds() / 10).max(seeds().min(20))
}

/// The figures of one run, for a measurement.
fn figures(report: &Report) -> String {
    format!(
        "B {:?} {} records {} spread {} decided {} had {} nothing {} again {:?} full {} root {}",
        report.shape,
        report.seed,
        report.records.len(),
        report.spread_in().as_millis(),
        report.decisions().len(),
        report.above_the_share(),
        report.came_to_nothing(),
        report.again(),
        report.full,
        report.root,
    )
}

/// Every run of `shape` holds.
fn holds(shape: Shape) {
    let runs = sweep(share(), |seed| {
        let report = run(seed, shape, RangeVariants::correct(), BOUND + REST);
        println!("{}", figures(&report));
        report.check(BOUND)
    });
    verdict(&runs).expect("the leaders spread out and rest");
}

#[test]
fn leaders_spread_out_from_one_node() {
    holds(Shape::Calm);
}

#[test]
fn the_work_goes_on_when_range_0s_leader_crashes() {
    holds(Shape::Crash);
}

#[test]
fn the_work_goes_on_when_range_0s_leader_is_cut_off() {
    holds(Shape::Cut);
}

#[test]
fn a_rebalancer_that_loses_its_office_in_a_round_decides_nothing_more() {
    holds(Shape::HandedOver);
}

#[test]
fn a_silent_node_gets_its_share_once_it_is_back() {
    holds(Shape::Silent);
}

#[test]
fn a_hand_over_that_comes_to_nothing_holds_up_nobody() {
    holds(Shape::Heir);
}

/// SHARD.md §10's `RebalancerIgnoresLeaders`: its task decides nothing, and the balance check says
/// so of the node that has them all.
#[test]
fn a_rebalancer_that_ignores_leaders_leaves_them_on_one_node() {
    let variants = RangeVariants::of(&[RangeVariant::RebalancerIgnoresLeaders]);
    let runs = sweep(share(), |seed| {
        let report = run(seed, Shape::Calm, variants, BOUND + REST);
        let said = report.check(BOUND).err();
        println!("V {said:?}");
        let named = said.as_ref().is_some_and(|said| said.contains("leaders"));
        let still = report.decisions().is_empty();
        let why = || {
            format!(
                "seed {seed}: {} decided, {said:?}",
                report.decisions().len()
            )
        };
        (named && still).then_some(()).ok_or_else(why)
    });
    verdict(&runs).expect("the balance check names the policy that ignores leaders");
}

/// How many seeds the run on five nodes has. It has no faults, and no more is asked of it than that
/// a node which was registered later gets leaders too.
const FIVE_SEEDS: u64 = 20;

/// Two nodes that are no bootstrap nodes vote on every user range, and each gets a leader.
#[test]
fn a_leader_goes_to_a_node_that_was_no_bootstrap_node() {
    let runs = sweep(FIVE_SEEDS, |seed| {
        let report = five::run(seed, BOUND + REST);
        println!(
            "F {seed} leads {:?} decided {:?}",
            report.leads(),
            report.decided()
        );
        report.check(BOUND)
    });
    verdict(&runs).expect("leaders go to nodes that were registered later");
}

// ---- probe, not for the tree ----

fn octet(addr: &std::net::SocketAddr) -> String {
    addr.ip().to_string().rsplit(['.', ':']).next().unwrap_or("?").to_owned()
}

fn short(text: String, most: usize) -> String {
    text.chars().take(most).collect()
}

/// What `payload` says about `range`, or about where a node is.
fn told(payload: &bytes::Bytes, range: u64) -> Vec<String> {
    use ananke_raft::types::Message as M;
    let mut out = Vec::new();
    if ananke_shard::is_ranged(payload) {
        if let Ok(asked) = ananke_shard::RangedRequest::decode(payload.clone()) {
            let text = format!("{:?}", asked.request.command);
            if text.contains("LookupNode") {
                out.push(format!("ASKS {text} client {:x}", asked.request.client));
            }
        } else if let Ok(answer) = ananke_shard::RangedResponse::decode(payload.clone())
            && answer.range.get() == 0
        {
            let text = short(format!("{:?}", answer.response.reply), 70);
            out.push(format!("ANSWERS root client {:x} seq {} {text}", answer.response.client, answer.response.seq));
        }
        return out;
    }
    let Ok(decoded) = ananke_shard::frame::decode(payload) else { return out };
    for tagged in decoded.messages {
        if tagged.range.get() != range { continue; }
        out.push(match &tagged.frame.message {
            M::AppendEntries { prev_index, entries, .. } => format!("append prev {prev_index} n {}", entries.len()),
            M::AppendEntriesResponse { success, match_index, hint, refused, incarnation, .. } => format!("appended {success} match {match_index} hint {hint} refused {refused} inc {incarnation}"),
            M::InstallSnapshot { last_index, take, offset, total, done, .. } => format!("chunk last {last_index} take {take} offset {offset} of {total} done {done}"),
            other => short(format!("{other:?}"), 150),
        });
    }
    out
}

#[test]
fn trial_slow_moves() {
    use ananke_env::TraceEvent as E;
    let runs = sweep(20, |seed| {
        let report = ananke_sim::balance::grown::run(seed, RangeVariants::correct(), Duration::from_secs(18));
        let mut lines = Vec::new();
        let (mut low, mut high) = (Vec::new(), Vec::new());
        let mut shown = [false, false];
        for moved in report.moves() {
            let at = |found: &ananke_env::sim::TraceRecord| found.at.duration_since(moved.began).as_micros() as f64 / 1000.0;
            let accepted = report.records.iter().find(|r| r.at >= moved.began && matches!(&r.event, E::RaftChangeAccepted { range, .. } if *range == moved.range));
            let created = report.records.iter().find(|r| r.at >= moved.began && r.node.is_some_and(|n| u64::from(n.get()) == moved.to) && matches!(&r.event, E::RangeCreated { range, .. } if *range == moved.range));
            let (Some(accepted), Some(created)) = (accepted, created) else {
                high.push(format!("r{} {}>{} never", moved.range, moved.from, moved.to));
                continue;
            };
            let leader = accepted.node.map_or(0, |n| u64::from(n.get()));
            let took = at(created) - at(accepted);
            if leader <= 3 { low.push(took); continue; }
            high.push(format!("r{} {}>{} by {leader} from +{} took {took:.0}", moved.range, moved.from, moved.to, moved.began.duration_since(report.began).as_millis()));
            let slow = usize::from(took > 1000.0);
            if seed > 1 || shown[slow] { continue; }
            shown[slow] = true;
            let mut said: Vec<(f64, String)> = Vec::new();
            let (from, to) = (accepted.at - Duration::from_millis(3), created.at + Duration::from_millis(3));
            for record in &report.records {
                if record.at < from || record.at > to { continue; }
                let node = record.node.map_or(0, |n| u64::from(n.get()));
                if let E::MessageSent { from, to, payload, .. } = &record.event {
                    let (from, to) = (octet(from), octet(to));
                    let ends = [leader.to_string(), moved.to.to_string()];
                    for text in told(payload, moved.range) {
                        let pair = ends.contains(&from) && ends.contains(&to);
                        let asks = text.starts_with("ASKS") && ends.contains(&from);
                        let answers = text.starts_with("ANSWERS") && ends.contains(&to);
                        if pair || asks || answers { said.push((at(record), format!("{from}>{to} {text}"))); }
                    }
                    continue;
                }
                let text = format!("{:?}", record.event);
                let of_it = text.contains(&format!("range: {},", moved.range)) || text.contains(&format!("range: {} ", moved.range));
                let snap = (node == leader || node == moved.to) && text.starts_with("RaftSnapshot");
                if of_it || snap { said.push((at(record), format!("n{node} {}", short(text, 170)))); }
            }
            let mut seen: std::collections::BTreeMap<String, usize> = std::collections::BTreeMap::new();
            let mut last: std::collections::BTreeMap<String, usize> = std::collections::BTreeMap::new();
            for (place, (_, text)) in said.iter().enumerate() { last.insert(text.clone(), place); }
            lines.push(format!("M {seed} r{} {}>{} by {leader} took {took:.1} ms, {} lines", moved.range, moved.from, moved.to, said.len()));
            for (place, (ms, text)) in said.iter().enumerate() {
                let count = seen.entry(text.clone()).or_default();
                *count += 1;
                if *count <= 2 || last.get(text) == Some(&place) { lines.push(format!("L {seed} r{} +{ms:.2} #{count} {text}", moved.range)); }
            }
        }
        low.sort_by(f64::total_cmp);
        println!("\nT {seed} by 1-3: {} of them, middle {:.0} most {:.0} | by 4-5: {high:?}\n{}", low.len(), low.get(low.len() / 2).copied().unwrap_or(0.0), low.last().copied().unwrap_or(0.0), lines.join("\n"));
        Ok::<(), String>(())
    });
    verdict(&runs).expect("a probe");
}
