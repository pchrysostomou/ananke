//! The network between three real nodes is cut, and the answers of every client are judged by the checker that the
//! simulator uses (D-333).
//!
//! `outside.rs` stops and kills them, and there nobody can ask a leader that is cut off and goes on. Here each node
//! runs on and its clients reach it, while the wires to the others are cut.

#[path = "support/cut.rs"]
mod cut;
#[path = "support/load.rs"]
#[allow(dead_code, reason = "another test uses the rest")]
mod load;
#[allow(dead_code, reason = "another test uses the rest")]
mod support;
#[path = "support/three.rs"]
mod three;

use std::collections::BTreeMap;
use std::fmt;
use std::time::Duration;

use ananke_client::Failed;
use ananke_env::{ClientOp, ClientResult, Clock, Environment, Instant, RealEnv, Rng};
use ananke_raft::apply::{Command as Asked, Outcome};
use ananke_raft::client::Reply;
use ananke_sim::lin::Op;
use cut::{WHOLE, Way, Ways, Wires, on_wires};
use load::{Book, CLIENTS, Cluster, Direct, Draws, Hand, Load};
use support::{KEYS, start};
use three::Node;

/// So soon after the end of a cut each node reaches each other one again. A node gives a try up after 5 s without an
/// answer, looks once more for 0.1 s, and pauses for 2 s at most before the next one (`net.rs`).
const JOINED: Duration = Duration::from_millis(5_000 + 100 + 2_000);

/// Two elections. A node waits for 2 s at most before it stands for one, which is twice `election_timeout_ms`. The
/// second is for a vote that was split.
const ELECTED: Duration = Duration::from_millis(2 * 2_000);

/// What a client adds. An operation that had begun takes 3 s at most ([`load::PATIENCE`]), and the next one asks each
/// of three nodes for 0.5 s who leads.
const ASKED: Duration = Duration::from_millis(3_000 + 3 * 500);

/// So soon after a cut begins the two nodes that still reach each other answer a write: the old leader gives the lead
/// up after two looks at who has answered, 1 s apart (`election_timeout_ms`), and then somebody else is elected.
const GOES_ON: Duration = Duration::from_millis(2 * 1_000)
    .saturating_add(ELECTED)
    .saturating_add(ASKED);

/// So soon after the end of a cut a write is answered.
const ANSWERED: Duration = JOINED.saturating_add(ELECTED).saturating_add(ASKED);

/// So soon after the end of a cut each node says whom it follows, or that it leads.
const NAMED: Duration = JOINED.saturating_add(ELECTED);

/// Who is cut off.
#[derive(Clone, Copy, PartialEq)]
enum Whom {
    /// One node and both others, in both directions.
    Alone,
    /// Nobody hears the node. It hears both others.
    Unheard,
    /// The node hears nobody. Both others hear it.
    Deaf,
    /// The node and another one, in both directions, and the third reaches both.
    Apart,
}

/// A node is killed as the cut begins, and starts again before it ends.
struct Kill {
    /// It is the node that is cut off. Otherwise it is one of the two others, and no two nodes are left.
    itself: bool,
    other: usize,
    away: Duration,
}

struct Cut {
    whom: Whom,
    /// The node is the one that leads the keys. Otherwise it is the first or the second of the two others.
    leads: bool,
    other: usize,
    way: Way,
    /// For how long the wires are cut, each time, and whole after it.
    times: Vec<(Duration, Duration)>,
    /// How long all is well before it.
    after: Duration,
    kill: Option<Kill>,
}

/// The cuts of a run, one after the other.
struct Plan {
    seed: u64,
    cuts: Vec<Cut>,
}

impl Plan {
    /// Each plan has each kind once. The seed draws the order, the times, and what is left open here.
    fn new(seed: u64) -> Self {
        let mut draws = Draws(seed);
        let mut cuts = Vec::new();
        for kind in 0..10 {
            let drawn = [Way::Silent, Way::Closed][draws.below(2)];
            let (whom, way, least, most) = match kind {
                // This one and the one in which it hears nobody last longer than GOES_ON, so the two others have to go
                // on before the end. A write after the end would count as well.
                0 => (Whom::Alone, Way::Silent, 11_000, 13_000),
                1 => (Whom::Alone, Way::Closed, 2_500, 5_000),
                2 => (Whom::Alone, drawn, 1_500, 3_000),
                3 | 4 => (Whom::Alone, drawn, 3_000, 6_000),
                5 => (Whom::Apart, drawn, 3_000, 6_000),
                6 => (Whom::Unheard, drawn, 3_000, 6_000),
                // The others hear the old leader all the time, so it has to give the lead up by itself.
                7 => (Whom::Deaf, drawn, 11_000, 13_000),
                8 => (Whom::Alone, Way::Closed, 200, 1_900),
                _ => {
                    let late = draws.millis(50, 1_500);
                    (Whom::Alone, Way::Slow(late), 3_000, 6_000)
                }
            };
            // Cuts that come and go, each shorter than the 2 s that a node waits at most before it stands.
            let times = if kind == 8 { 3 + draws.below(3) } else { 1 };
            let time = |at: usize| {
                let long = draws.millis(least, most);
                let whole = if at + 1 < times {
                    draws.millis(100, 1_500)
                } else {
                    Duration::ZERO
                };
                (long, whole)
            };
            let times = (0..times).map(time).collect();
            let kill = (kind == 4).then(|| Kill {
                itself: draws.below(2) == 0,
                other: draws.below(2),
                away: draws.millis(500, 2_500),
            });
            cuts.push(Cut {
                whom,
                leads: kind != 3,
                other: draws.below(2),
                way,
                times,
                after: draws.millis(0, 1_000),
                kill,
            });
        }
        for at in (1..cuts.len()).rev() {
            cuts.swap(at, draws.below(at + 1));
        }
        Self { seed, cuts }
    }
}

impl fmt::Display for Cut {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let who = if self.leads {
            "the node that leads"
        } else {
            "another node"
        };
        let whom = match self.whom {
            Whom::Alone => "and both others",
            Whom::Unheard => "is heard by nobody",
            Whom::Deaf => "hears nobody",
            Whom::Apart => "and one other",
        };
        write!(f, "{who} {whom}, {:?}, for {:?}", self.way, self.times)?;
        if let Some(Kill { itself, away, .. }) = &self.kill {
            let killed = if *itself {
                "it is"
            } else {
                "one of the others is"
            };
            write!(f, ", and {killed} killed for {away:?}")?;
        }
        Ok(())
    }
}

impl fmt::Display for Plan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let seed = self.seed;
        write!(
            f,
            "the plan of seed {seed} (ANANKE_OUTSIDE_SEED={seed} repeats it, and not the run):"
        )?;
        for cut in &self.cuts {
            write!(f, "\n  after {:?} {cut}", cut.after)?;
        }
        Ok(())
    }
}

/// What one cut did.
struct Was {
    node: usize,
    /// From when to when the wires were cut.
    times: Vec<(Instant, Instant)>,
    /// From when to when no two nodes reached each other: one was cut off and another one killed.
    none: Option<(Instant, Instant)>,
    /// All wires are whole.
    back: Instant,
    /// How long after that the lead had gone over each wire that was cut, one node after the other.
    tour: Vec<Duration>,
    /// How much was lost, closed or late.
    cut: u64,
}

impl Cut {
    /// The node reaches no other, or hears none. So it can do no write and give no value.
    fn reaches_none(&self) -> bool {
        self.whom != Whom::Apart && !matches!(self.way, Way::Slow(_))
    }
}

/// Lets the cut go on until `until`. Meanwhile the node that is `asked` is asked by hand for a write each 100 ms, and no
/// other node is. Each write has a key of its own, and stays open where the node does not say that it is done.
async fn goes_on(hand: &Hand<'_>, asked: Option<usize>, until: Instant) {
    let Some(node) = asked else {
        return hand.env.clock().sleep_until(until).await;
    };
    let direct = Direct::new(&hand.env, hand.nodes[node].addr).await;
    let mut open = BTreeMap::new();
    let ends = |call: Instant, op, ret, ended| {
        let (process, seq, result) = (400 + node as u64, call.as_nanos(), None);
        let op = Op {
            process,
            seq,
            call,
            ret,
            op,
            result,
        };
        hand.book.with(|book| book.ends(op, ended));
    };
    let mut next = hand.now();
    while hand.now() < until {
        if hand.now() >= next {
            let ((key, value), call) = (hand.book.with(Book::once), hand.now());
            let op = ClientOp::Put {
                key: key.clone(),
                value: value.clone(),
            };
            open.insert(
                direct.ask(KEYS, Asked::Put { key, value }).await,
                (call, op),
            );
            next = call + Duration::from_millis(100);
        }
        if let Some((seq, Reply::Outcome(Outcome::Done))) = direct.hear(next.min(until)).await
            && let Some((call, op)) = open.remove(&seq)
        {
            ends(call, op, Some(hand.now()), Ok(ClientResult::Done));
        }
    }
    for (call, op) in open.into_values() {
        ends(call, op, None, Err(Failed::Unknown));
    }
}

/// Asks each node until it says whom it follows, or that it leads the keys. That takes a word from a leader.
async fn each_says(hand: &mut Hand<'_>, until: Instant) {
    for at in 0..3 {
        let direct = Direct::new(&hand.env, hand.nodes[at].addr).await;
        loop {
            direct.ask(KEYS, Asked::DescribeRange).await;
            match direct.hear(hand.now() + Duration::from_millis(200)).await {
                Some((_, Reply::NotLeader { leader: Some(_) } | Reply::Outcome(_))) => break,
                _ if hand.now() > until => {
                    let id = at + 1;
                    hand.wrong.push(format!(
                        "node {id} does not say whom it follows within {NAMED:?} of the end of a cut"
                    ));
                    break;
                }
                _ => hand.env.clock().sleep(Duration::from_millis(20)).await,
            }
        }
    }
}

/// One cut, until each wire of it has been used again.
async fn does(hand: &mut Hand<'_>, wires: &mut Wires, cut: &Cut) -> Option<Was> {
    hand.env.clock().sleep(cut.after).await;
    if !hand.all_run() {
        return None;
    }
    let leads = hand.leader().await?;
    let node = match cut.leads {
        true => leads,
        false => (leads + 1 + cut.other) % 3,
    };
    let (first, second) = ((node + 1 + cut.other) % 3, (node + 2 - cut.other) % 3);
    let mut ways: Ways = WHOLE;
    let others = match cut.whom {
        Whom::Apart => vec![first],
        _ => vec![first, second],
    };
    for other in others {
        if cut.whom != Whom::Deaf {
            ways[node][other] = cut.way;
        }
        if cut.whom != Whom::Unheard {
            ways[other][node] = cut.way;
        }
    }
    let (env, before) = (hand.env.clone(), wires.cut());
    let asked = cut.reaches_none().then_some(node);
    let (mut times, mut none) = (Vec::new(), None);
    for (long, whole) in &cut.times {
        wires.become_so(&env, &ways).await;
        let since = hand.now();
        if let Some(kill) = &cut.kill {
            let who = match (kill.itself, kill.other) {
                (true, _) => node,
                (false, 0) => first,
                (false, _) => second,
            };
            hand.kills(who);
            let gone = hand.now();
            goes_on(hand, asked, since + kill.away).await;
            if !kill.itself {
                none = Some((gone, hand.now()));
            }
            hand.nodes[who].running = Some(start(&hand.nodes[who].dir));
        }
        goes_on(hand, asked, since + *long).await;
        times.push((since, hand.now()));
        wires.become_so(&env, &WHOLE).await;
        env.clock().sleep(*whole).await;
    }
    let back = hand.now();
    let cut_by_now = wires.cut() - before;
    each_says(hand, back + NAMED).await;
    let tour = match cut.whom {
        Whom::Apart => vec![node, first, node],
        _ => vec![first, node, second, node, first],
    };
    let mut times_of_tour = Vec::new();
    for next in tour {
        if !hand.catches_up(next).await {
            return None;
        }
        times_of_tour.push(hand.now() - back);
    }
    Some(Was {
        node: node + 1,
        times,
        none,
        back,
        tour: times_of_tour,
        cut: cut_by_now,
    })
}

/// The load with the cuts of `plan`, and what each of them did.
async fn run(env: RealEnv, nodes: &mut [Node], wires: &mut Wires, plan: &Plan) -> (Vec<Was>, Load) {
    let mut hand = Hand::begins(env, nodes).await;
    let mut cuts = Vec::new();
    for cut in &plan.cuts {
        match does(&mut hand, wires, cut).await {
            Some(was) => cuts.push(was),
            None => break,
        }
    }
    (cuts, hand.ends().await)
}

/// What is wrong with what `cut` did, but for the order of the answers.
fn judges(cut: &Cut, was: &Was, load: &Load) -> Vec<String> {
    let mut wrong = Vec::new();
    let node = was.node;
    let within = |op: &&Op, (since, until): (Instant, Instant)| {
        op.call >= since && op.ret.is_some_and(|ret| ret <= until)
    };
    let done = |op: &&Op| op.result == Some(ClientResult::Done);
    // These ask this node alone: its client, and the reads and the writes by hand.
    let asks = [CLIENTS, 299, 399].map(|before| before + node as u64);
    let own = |op: &&Op| asks.contains(&op.process);
    let mut values = 0;
    for (since, until) in was.times.iter().filter(|_| cut.reaches_none()) {
        for what in ["done", "given"] {
            let is = |op: &&Op| done(op) == (what == "done") && within(op, (*since, *until));
            let ops: Vec<_> = load.ops.iter().filter(own).filter(is).collect();
            let Some(last) = ops.iter().filter_map(|op| op.ret).max() else {
                continue;
            };
            values += if what == "given" { ops.len() } else { 0 };
            // Each takes a word from another node. A read would not, had this program the lease of a leader.
            wrong.push(format!(
                "{what} by node {node}, which reached nobody: {} answers, the last one {:?} after the cut, and the \
                 first was {:?}",
                ops.len(),
                last - *since,
                ops[0]
            ));
        }
    }
    if let Some(time) = was.none {
        for op in load.ops.iter().filter(done).filter(|op| within(op, time)) {
            wrong.push(format!(
                "done while no two nodes reached each other: {op:?}"
            ));
        }
    }
    let since = was.times[0].0;
    let (begun, ended) = (load.first_write(since), load.first_write(was.back));
    println!(
        "node {node}: {cut}: cut at {:?}, {} lost, closed or late; a write is answered {begun:?} after the cut and \
         {ended:?} after its end; it gave {values} values meanwhile; the lead has gone over each wire after {:?}",
        since - load.began,
        was.cut,
        was.tour,
    );
    let late = |took: Option<Duration>, most: Duration| took.is_none_or(|took| took > most);
    let two_go_on = cut.times.len() == 1 && cut.kill.is_none() && !matches!(cut.way, Way::Slow(_));
    if two_go_on && late(begun, GOES_ON) {
        wrong.push(format!(
            "no write is answered within {GOES_ON:?} of the cut of node {node}: {begun:?}"
        ));
    }
    if late(ended, ANSWERED) {
        wrong.push(format!("no write is answered within {ANSWERED:?} of the end of the cut of node {node}: {ended:?}"));
    }
    if was.cut == 0 {
        wrong.push(format!(
            "the wires of node {node} were cut, and nothing was lost, closed or late"
        ));
    }
    wrong
}

#[test]
fn every_answer_of_three_nodes_on_cut_wires_fits_one_order() {
    let named = std::env::var("ANANKE_OUTSIDE_SEED").ok();
    let named = named.map(|seed| seed.parse().expect("ANANKE_OUTSIDE_SEED is a number"));
    let drawn = || RealEnv::run(|env| async move { env.rng().next_u64() });
    fits_one_order(&Plan::new(named.unwrap_or_else(drawn)));
}

/// Three processes, the clients and the cuts of `plan`. It panics with all that was wrong.
fn fits_one_order(plan: &Plan) {
    println!("{plan}");
    let (nodes, ground, mut wires) = on_wires();
    let mut cluster = Cluster::founded(nodes, ground);
    let (cuts, mut load) = RealEnv::run(|env| run(env, &mut cluster.nodes, &mut wires, plan));
    let wrong = plan.cuts.iter().zip(&cuts);
    let wrong: Vec<_> = wrong
        .flat_map(|(cut, was)| judges(cut, was, &load))
        .collect();
    load.wrong.extend(wrong);
    load.holds(&cluster, plan);
}
