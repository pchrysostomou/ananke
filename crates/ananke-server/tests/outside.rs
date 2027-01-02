//! Three nodes as processes, one at a time killed or stopped, and the answers of every client judged by the
//! checker that the simulator uses (D-325).

#[path = "support/load.rs"]
#[allow(dead_code, reason = "another test uses the rest")]
mod load;
#[allow(dead_code, reason = "another test uses the rest")]
mod support;
#[path = "support/three.rs"]
mod three;

use std::collections::BTreeMap;
use std::fmt;
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use ananke_client::{Failed, Reason};
use ananke_env::{ClientOp, ClientResult, Clock, Environment, Instant, RealEnv, Rng};
use ananke_raft::apply::{Command as Asked, Outcome};
use ananke_raft::client::Reply;
use ananke_sim::lin::Op;
use bytes::Bytes;
use load::{Book, Cluster, Direct, Draws, Hand, Load, MINUTE, caught, judged};
use support::{KEYS, start};
use three::{Node, three};

/// A write is answered so soon after each fault, and so soon after the end of each. Somebody else leads after one
/// to two seconds, and longer where a vote is split. In the forty runs of 53165247042 the longest was 3.1 s.
const ANSWERED: Duration = Duration::from_secs(10);

/// One node is away for a while.
struct Fault {
    /// It is the node that leads the keys. Otherwise it is the first or the second of the two others.
    leads: bool,
    other: usize,
    /// It is stopped and goes on later (SIGSTOP, SIGCONT). Otherwise it is killed (SIGKILL) and starts again.
    stops: bool,
    away: Duration,
    /// How long all three run before it.
    after: Duration,
    /// The node that leads is alone before it is away.
    alone: Option<Alone>,
}

/// Both others stand still for so long, or are killed and start again after it.
struct Alone {
    stops: bool,
    long: Duration,
}

fn way(stops: bool) -> &'static str {
    if stops { "stopped" } else { "killed" }
}

/// The faults of a run, one after the other.
struct Plan {
    seed: u64,
    faults: Vec<Fault>,
}

impl Plan {
    /// Each plan has each kind once: the node that leads or another one, stopped or killed, for so short that
    /// nobody else takes the lead, or for so long that somebody does. And once the node that leads is left alone
    /// before it is stopped or killed itself. The seed draws the order, the times, and which of the two each time is.
    fn new(seed: u64) -> Self {
        let mut draws = Draws(seed);
        let mut faults = Vec::new();
        for kind in 0..8 {
            let long = kind & 4 != 0;
            faults.push(Fault {
                leads: kind & 1 != 0,
                other: draws.below(2),
                stops: kind & 2 != 0,
                away: match long {
                    true => draws.millis(3_000, 10_000),
                    false => draws.millis(200, 1_500),
                },
                after: draws.millis(0, 1_000),
                alone: None,
            });
        }
        faults.push(Fault {
            leads: true,
            other: 0,
            stops: draws.below(2) == 0,
            away: draws.millis(3_000, 6_000),
            after: draws.millis(0, 1_000),
            alone: Some(Alone {
                stops: draws.below(2) == 0,
                long: draws.millis(500, 3_000),
            }),
        });
        for at in (1..faults.len()).rev() {
            faults.swap(at, draws.below(at + 1));
        }
        Self { seed, faults }
    }
}

impl fmt::Display for Plan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let seed = self.seed;
        write!(
            f,
            "the plan of seed {seed} (ANANKE_OUTSIDE_SEED={seed} repeats it, and not the run):"
        )?;
        for fault in &self.faults {
            let who = match (fault.leads, fault.other) {
                (true, _) => "the node that leads",
                (false, 0) => "the first of the two others",
                (false, _) => "the second of the two others",
            };
            let what = way(fault.stops);
            let (after, away) = (fault.after, fault.away);
            write!(f, "\n  after {after:?} ")?;
            if let Some(Alone { stops, long }) = &fault.alone {
                write!(f, "both others are {} for {long:?}, and ", way(*stops))?;
            }
            write!(f, "{who} is {what}, for {away:?}")?;
        }
        Ok(())
    }
}

/// Lets the other tasks run, above all the one that sends.
async fn gives_way() {
    let mut gave = false;
    let again = |context: &mut Context<'_>| {
        if std::mem::replace(&mut gave, true) {
            return Poll::Ready(());
        }
        context.waker().wake_by_ref();
        Poll::Pending
    };
    std::future::poll_fn(again).await;
}

/// Asks for a key about every 100 µs until it is `enough`. A node that goes on reads its connections in the order in
/// which something came for it. So this one is among the first, and what is asked on it later is read with it.
async fn keeps_asking(direct: Arc<Direct>, enough: Arc<AtomicBool>) {
    while !enough.load(Ordering::Relaxed) {
        let key = Book::key(0, 0);
        direct.ask(KEYS, Asked::Get { key }).await;
        // The system's timers are not that fine.
        let next = direct.env.clock().now() + Duration::from_micros(100);
        while direct.env.clock().now() < next {
            gives_way().await;
        }
    }
}

/// The load with the faults of `plan`, and what each of them did.
async fn run(env: RealEnv, nodes: &mut [Node], plan: &Plan) -> (Vec<Was>, Load) {
    let mut hand = Hand::begins(env, nodes).await;
    let mut faults = Vec::new();
    for fault in &plan.faults {
        match hand.does(fault).await {
            Some(was) => faults.push(was),
            None => break,
        }
    }
    (faults, hand.ends().await)
}

/// What one fault did, each time since the load began.
struct Was {
    node: usize,
    led: bool,
    /// "killed" or "stopped".
    what: &'static str,
    /// From when to when it was alone: both others stood still, and it did not yet.
    alone: Option<(Instant, Instant)>,
    /// From here on it was away and both others ran.
    at: Instant,
    back: Instant,
    caught_up: Instant,
    /// What it said to the reads that it was asked while it stood still.
    said: Vec<String>,
}

/// What `ps` says of the state of a process, and nothing where there is none. It holds its thread for the few
/// milliseconds that `ps` takes, as `Hand::signal` does with `kill`. That is the thread of the test itself, and the
/// clients go on meanwhile on those of the runtime.
fn state_of(process: &str) -> String {
    let says = Command::new("ps")
        .args(["-o", "state=", "-p", process])
        .output();
    let state = String::from_utf8(says.expect("ps").stdout).expect("a state");
    state.trim().to_owned()
}

impl Hand<'_> {
    /// Waits until the process of `node`, which was sent SIGSTOP, stands still. One that has ended by itself never
    /// does, and then this writes down what is wrong.
    async fn stands_still(&mut self, node: usize) -> bool {
        let (process, end) = (self.process(node), self.now() + MINUTE);
        loop {
            let state = state_of(&process);
            if state.starts_with('T') {
                return true;
            }
            // Z: it has ended, and nobody has asked yet how it did. Nothing: it is gone.
            if state.is_empty() || state.starts_with('Z') || self.now() > end {
                if self.all_run() {
                    let id = node + 1;
                    self.wrong.push(format!(
                        "node {id} does not stand still, its state is {state:?}"
                    ));
                }
                return false;
            }
            self.env.clock().sleep(Duration::from_millis(1)).await;
        }
    }

    /// Takes both nodes but `node` away, and comes back after the time of `alone`, with the moment since when they
    /// are away. Where one of them does not stand still, both go on and there is no such moment.
    async fn leaves_alone(&mut self, node: usize, alone: &Alone) -> Option<Instant> {
        let others = [(node + 1) % 3, (node + 2) % 3];
        for other in others {
            if !alone.stops {
                self.kills(other);
                continue;
            }
            self.signal(other, "-STOP");
            if !self.stands_still(other).await {
                for other in others {
                    if self.nodes[other].running.is_some() {
                        self.signal(other, "-CONT");
                    }
                }
                return None;
            }
        }
        let since = self.now();
        self.env.clock().sleep_until(since + alone.long).await;
        Some(since)
    }

    /// Both nodes but `node` run again. Two do from then on, which is the moment that it gives.
    fn others_go_on(&mut self, node: usize, alone: &Alone) -> Instant {
        for other in (0..3).filter(|other| *other != node) {
            if alone.stops {
                self.signal(other, "-CONT");
            } else {
                self.nodes[other].running = Some(start(&self.nodes[other].dir));
            }
        }
        self.now()
    }

    /// One fault, until the node is back and has caught up.
    async fn does(&mut self, fault: &Fault) -> Option<Was> {
        self.env.clock().sleep(fault.after).await;
        if !self.all_run() {
            return None;
        }
        let leads = self.leader().await?;
        let node = match fault.leads {
            true => leads,
            false => (leads + 1 + fault.other) % 3,
        };
        let (mut asked, mut last) = (BTreeMap::new(), None);
        let direct = Arc::new(Direct::new(&self.env, self.nodes[node].addr).await);
        let since = match &fault.alone {
            Some(alone) => Some(self.leaves_alone(node, alone).await?),
            None => None,
        };
        let mut at = self.now();
        let alone = since.map(|since| (since, at));
        if fault.stops {
            // It ended by itself before the others were killed. `kills` has written down how, and nobody is there to stop.
            self.nodes[node].running.as_ref()?;
            // The connections stand before the node does, in both directions.
            direct.ask(KEYS, Asked::DescribeRange).await;
            direct.hear(self.now() + Duration::from_millis(100)).await;
            let enough = Arc::new(AtomicBool::new(false));
            self.env.spawn(
                "asks",
                caught(
                    self.book.clone(),
                    keeps_asking(direct.clone(), enough.clone()),
                ),
            );
            self.env.clock().sleep(Duration::from_millis(5)).await;
            self.signal(node, "-STOP");
            enough.store(true, Ordering::Relaxed);
            if let Some(alone) = &fault.alone {
                at = self.others_go_on(node, alone);
            }
            self.env.clock().sleep_until(at + fault.away).await;
            // The node has these in hand when it goes on, as from a client that stood still with it.
            let keys = self.book.with(|book| {
                let now = |(row, (turn, _)): (usize, &(u64, usize))| Book::key(row, *turn);
                book.rows.iter().enumerate().map(now).collect::<Vec<_>>()
            });
            for key in keys {
                let (call, get) = (self.now(), Asked::Get { key: key.clone() });
                asked.insert(direct.ask(KEYS, get).await, (call, key));
            }
            last = Some(direct.ask(KEYS, Asked::DescribeRange).await);
            self.signal(node, "-CONT");
        } else {
            self.kills(node);
            if let Some(alone) = &fault.alone {
                at = self.others_go_on(node, alone);
            }
            self.env.clock().sleep_until(at + fault.away).await;
            self.nodes[node].running = Some(start(&self.nodes[node].dir));
        }
        let back = self.now();
        let mut said = Vec::new();
        // A node that does not lead lets a `get` run out, and says to the last question whom it takes for the leader.
        while let Some(wanted) = last {
            let Some((seq, reply)) = direct.hear(back + ANSWERED).await else {
                let (id, away) = (node + 1, fault.away);
                self.wrong.push(format!(
                    "node {id} stood still for {away:?} and gives no answer to the questions by hand in {ANSWERED:?}"
                ));
                break;
            };
            let now = self.now();
            if seq == wanted {
                let leads = matches!(reply, Reply::Outcome(Outcome::Value(Some(_))));
                let says = if leads {
                    "I lead".into()
                } else {
                    format!("{reply:?}")
                };
                said.push(format!("{says} after {:?}", now - back));
                last = None;
            }
            // The others were only there to be the first.
            let Some((call, key)) = asked.remove(&seq) else {
                continue;
            };
            said.push(format!("{reply:?} after {:?}", now - back));
            if let Reply::Outcome(Outcome::Value(value)) = reply {
                let (process, ret, result) = (100 + node as u64, Some(now), None);
                let (op, seq) = (ClientOp::Get { key }, call.as_nanos());
                let op = Op {
                    process,
                    seq,
                    call,
                    ret,
                    op,
                    result,
                };
                self.book
                    .with(|book| book.ends(op, Ok(ClientResult::Value(value))));
            }
        }
        self.catches_up(node).await.then(|| Was {
            node: node + 1,
            led: node == leads,
            what: way(fault.stops),
            alone,
            at,
            back,
            caught_up: self.now(),
            said,
        })
    }
}

#[test]
fn every_answer_of_three_real_nodes_fits_one_order() {
    let named = std::env::var("ANANKE_OUTSIDE_SEED").ok();
    let named = named.map(|seed| seed.parse().expect("ANANKE_OUTSIDE_SEED is a number"));
    let drawn = || RealEnv::run(|env| async move { env.rng().next_u64() });
    fits_one_order(&Plan::new(named.unwrap_or_else(drawn)));
}

/// Three processes, the clients and the faults of `plan`. It panics with all that was wrong.
fn fits_one_order(plan: &Plan) {
    println!("{plan}");
    let (nodes, ground) = three("");
    let mut cluster = Cluster::founded(nodes, ground);
    let (faults, mut run) = RealEnv::run(|env| run(env, &mut cluster.nodes, plan));
    let mut wrong = Vec::new();
    for was in &faults {
        let first = |since| run.first_write(since);
        println!(
            "node {} (it led: {}) is {} at {:?}, alone for {:?} before: back after {:?}, caught up after {:?} more; \
             a write is answered {:?} after the fault and {:?} after the return; it said {:?}",
            was.node,
            was.led,
            was.what,
            was.at - run.began,
            was.alone.map(|(since, until)| until - since),
            was.back - was.at,
            was.caught_up - was.back,
            first(was.at),
            first(was.back),
            was.said,
        );
        // One of three is no majority. So a write that began while it was alone cannot end well before it is over.
        if let Some((since, until)) = was.alone {
            let done = |op: &&Op| op.result == Some(ClientResult::Done);
            let in_it = |op: &&Op| op.call >= since && op.ret.is_some_and(|ret| ret <= until);
            for op in run.ops.iter().filter(done).filter(in_it) {
                wrong.push(format!("done while node {} was alone: {op:?}", was.node));
            }
        }
        for (since, what) in [(was.at, "fault"), (was.back, "return")] {
            if first(since).is_none_or(|took| took > ANSWERED) {
                let took = first(since);
                wrong.push(format!(
                    "no write is answered within {ANSWERED:?} of the {what} of node {}: {took:?}",
                    was.node
                ));
            }
        }
    }
    run.wrong.extend(wrong);
    run.holds(&cluster, plan);
}

/// A history by hand, in which each operation begins after the end of the one before: what the checker says.
fn by_hand(ops: &[(ClientOp, Result<ClientResult, Failed>)]) -> Vec<String> {
    let mut book = Book::default();
    for (at, (op, ended)) in ops.iter().enumerate() {
        let at = at as u64;
        let (call, ret) = (Instant::from_nanos(2 * at), Instant::from_nanos(2 * at + 1));
        let (process, seq, ret, op, result) = (1, at, Some(ret), op.clone(), None);
        book.ends(
            Op {
                process,
                seq,
                call,
                ret,
                op,
                result,
            },
            ended.clone(),
        );
    }
    judged(&book.ops)
}

/// Each kind of a wrong answer is judged wrong, and a write whose end nobody knows may come late.
#[test]
fn a_wrong_answer_of_each_kind_fits_no_order() {
    let key = || Book::key(0, 0);
    let put = |value: &'static str| ClientOp::Put {
        key: key(),
        value: value.into(),
    };
    let gives = |value: Option<&'static str>| {
        let value = value.map(Bytes::from);
        (ClientOp::Get { key: key() }, Ok(ClientResult::Value(value)))
    };
    let done = || Ok(ClientResult::Done);
    let not_done = || Err(Failed::NotDone(Reason::NoLeader));
    let wrong = [
        (
            "an old value",
            vec![(put("a"), done()), (put("b"), done()), gives(Some("a"))],
        ),
        ("a lost write", vec![(put("a"), done()), gives(None)]),
        (
            "a write that was not done",
            vec![(put("a"), not_done()), gives(Some("a"))],
        ),
        (
            "a delete that was not done",
            vec![
                (put("a"), done()),
                (ClientOp::Delete { key: key() }, not_done()),
                gives(None),
            ],
        ),
        (
            "a value that was there and is gone",
            vec![
                (put("a"), Err(Failed::Unknown)),
                gives(Some("a")),
                gives(None),
            ],
        ),
    ];
    for (kind, ops) in wrong {
        let says = by_hand(&ops);
        assert!(
            says.len() == 1 && says[0].starts_with("linearizability: key"),
            "{kind}: {says:?}"
        );
    }
    let late = [
        (put("a"), Err(Failed::Unknown)),
        gives(None),
        gives(Some("a")),
    ];
    assert_eq!(
        by_hand(&late),
        Vec::<String>::new(),
        "a write that comes late"
    );
}
