//! Three nodes as processes, one at a time killed or stopped, and the answers of every client judged by the
//! checker that the simulator uses (D-325).
//!
//! The simulator runs the code of a node on a clock, a network and a disk of its own. Here they are the real
//! ones. The clients write, read and delete a few keys at the same time, and each key's answers have to fit
//! one order of all its operations (`sim/lin.rs`).
//!
//! Nothing closes an operation whose end nobody knows, as the trace does in the simulator. So it stays open
//! to the end of the history, and the clients go on with a new key. A write that is *not done* is left out: no
//! other write has its value, so a read that gives it fits no order.

// The other tests use the rest of it.
#[allow(dead_code)]
mod support;
#[path = "support/three.rs"]
mod three;

use std::collections::BTreeMap;
use std::fmt;
use std::net::SocketAddr;
use std::pin::pin;
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use ananke_client::{Client, ClientConfig, Failed, Reason};
use ananke_env::{
    ClientOp, ClientResult, Clock, Either, Environment, Instant, Network, RealEnv, Rng, Socket,
    race,
};
use ananke_raft::apply::{Command as Asked, Outcome};
use ananke_raft::client::{Reply, Request};
use ananke_raft::types::ServerId;
use ananke_shard::RangeId;
use ananke_shard::client::{RangedRequest, RangedResponse};
use ananke_shard::identity::Named;
use ananke_shard::system::META_RANGE;
use ananke_sim::lin::{self, History, Op};
use bytes::Bytes;
use support::{KEYS, start, typed, write};
use three::{Ground, Node, three};

/// The clients that know all three nodes. Each node has one more that knows nobody else, so a node that led
/// before it stood still is asked as soon as it goes on.
const CLIENTS: u64 = 6;

/// How many keys are in use at one time.
const AT_ONCE: usize = 3;

/// After how many operations the clients go on with a new key. The search of the checker grows with them.
const EACH: usize = 100;

/// How long an operation may take. A write that was on its way to a node that is killed waits so long for its
/// answer, and the client does nothing else.
const PATIENCE: Duration = Duration::from_secs(3);

/// A write is answered so soon after each fault, and so soon after the end of each. Somebody else leads after one
/// to two seconds, and longer where a vote is split. In the four cases of run 53158527409 the longest was 1.7 s.
const ANSWERED: Duration = Duration::from_secs(10);

/// The first number of the questions whose answers nobody reads.
const UNREAD: u64 = 1_000;

/// For how long the test waits for what a cluster does by itself. It is far more than any of it takes.
const MINUTE: Duration = Duration::from_secs(60);

/// A plan's numbers, which come from its seed alone (SplitMix64).
struct Draws(u64);

impl Draws {
    fn draw(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, bound: usize) -> usize {
        usize::try_from(self.draw() % bound as u64).expect("below a length")
    }

    fn millis(&mut self, least: u64, most: u64) -> Duration {
        Duration::from_millis(least + self.draw() % (most - least + 1))
    }
}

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
}

/// The faults of a run, one after the other.
struct Plan {
    seed: u64,
    faults: Vec<Fault>,
}

impl Plan {
    /// Each plan has each kind once: the node that leads or another one, stopped or killed, for so short that
    /// nobody else takes the lead, or for so long that somebody does. The seed draws the order and the times.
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
            });
        }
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
            let what = if fault.stops { "stopped" } else { "killed" };
            let (after, away) = (fault.after, fault.away);
            write!(f, "\n  after {after:?} {who} is {what}, for {away:?}")?;
        }
        Ok(())
    }
}

/// What the clients share: the keys in use, and the operations that have ended.
#[derive(Default)]
struct Book {
    /// For each key in use, which one it is in its row, and how many operations it has had.
    rows: [(u64, usize); AT_ONCE],
    ops: Vec<Op>,
    not_done: BTreeMap<String, usize>,
    /// The values that were written.
    values: u64,
    /// The load is over, and so many clients have ended.
    over: bool,
    ended: u64,
}

impl Book {
    fn key(row: usize, turn: u64) -> Bytes {
        format!("key-{row}-{turn}").into()
    }

    /// The next operation of a client, by a number that was drawn.
    fn next(&mut self, drawn: u64) -> ClientOp {
        let mut draws = Draws(drawn);
        let row = draws.below(AT_ONCE);
        let (turn, begun) = &mut self.rows[row];
        *begun += 1;
        if *begun > EACH {
            (*turn, *begun) = (*turn + 1, 1);
        }
        let key = Self::key(row, *turn);
        match draws.below(20) {
            0..=8 => {
                self.values += 1;
                let value = format!("v{}", self.values).into();
                ClientOp::Put { key, value }
            }
            9..=10 => ClientOp::Delete { key },
            // An older key is read too. Nobody writes it any more, but for a write that comes late.
            11 => {
                let old = draws.draw() % (*turn + 1);
                let key = Self::key(row, old);
                ClientOp::Get { key }
            }
            _ => ClientOp::Get { key },
        }
    }

    /// Writes down how an operation ended.
    fn ends(&mut self, op: Op, ended: Result<ClientResult, Failed>) {
        let (ret, result) = match ended {
            Ok(result) => (op.ret, Some(result)),
            Err(Failed::NotDone(why)) => {
                *self.not_done.entry(format!("{why:?}")).or_default() += 1;
                return;
            }
            // It may still happen, so the key gets no further operation that overlaps it.
            Err(Failed::Unknown) => {
                for (row, (turn, begun)) in self.rows.iter_mut().enumerate() {
                    if *op.op.key() == Self::key(row, *turn) {
                        (*turn, *begun) = (*turn + 1, 0);
                    }
                }
                (None, None)
            }
        };
        self.ops.push(Op { ret, result, ..op });
    }

    /// Every key that was in use.
    fn keys(&self) -> Vec<Bytes> {
        let row = |(row, (turn, _)): (usize, &(u64, usize))| {
            (0..=*turn).map(move |turn| Self::key(row, turn))
        };
        self.rows.iter().enumerate().flat_map(row).collect()
    }
}

/// The book, which the clients of one run share.
#[derive(Clone, Default)]
struct Shared(Arc<Mutex<Book>>);

impl Shared {
    fn with<T>(&self, does: impl FnOnce(&mut Book) -> T) -> T {
        does(&mut self.0.lock().unwrap_or_else(PoisonError::into_inner))
    }

    /// Runs `op` by `client`, and writes down how it ended.
    async fn runs(
        &self,
        env: &RealEnv,
        client: &mut Client<RealEnv>,
        process: u64,
        op: ClientOp,
    ) -> bool {
        let call = env.clock().now();
        let ended = match op.clone() {
            ClientOp::Put { key, value } => {
                client.put(key, value).await.map(|()| ClientResult::Done)
            }
            ClientOp::Delete { key } => client.delete(key).await.map(|()| ClientResult::Done),
            ClientOp::Get { key } | ClientOp::Cas { key, .. } => {
                client.get(key).await.map(ClientResult::Value)
            }
        };
        let ret = Some(env.clock().now());
        let done = ended.is_ok();
        let (seq, result) = (call.as_nanos(), None);
        let op = Op {
            process,
            seq,
            call,
            ret,
            op,
            result,
        };
        self.with(|book| book.ends(op, ended));
        done
    }
}

/// A client does one operation after the other until the load is over.
async fn works(env: RealEnv, mut client: Client<RealEnv>, process: u64, book: Shared) {
    while let Some(op) = book.with(|book| (!book.over).then(|| book.next(env.rng().next_u64()))) {
        book.runs(&env, &mut client, process, op).await;
    }
    book.with(|book| book.ended += 1);
}

/// A client of the nodes `ids`.
async fn client(env: &RealEnv, nodes: &[Node], ids: &[usize]) -> Client<RealEnv> {
    let any = "127.0.0.1:0".parse().expect("an address");
    let servers = ids
        .iter()
        .map(|id| (ServerId(*id as u64), nodes[id - 1].addr));
    let mut config = ClientConfig::new(any, servers.collect());
    config.named = true;
    config.patience = PATIENCE;
    Client::new(env.clone(), config).await.expect("a socket")
}

/// Questions to one node by hand. Nothing is asked before them, and no other node is asked.
struct Direct {
    env: RealEnv,
    sock: Named<RealEnv>,
    to: SocketAddr,
    client: u64,
}

impl Direct {
    async fn new(env: &RealEnv, to: SocketAddr) -> Self {
        let any = "127.0.0.1:0".parse().expect("an address");
        let sock = env.net().bind(any).await.expect("a socket");
        let (client, sock) = (env.rng().next_u64() >> 3, Named::client(env.clone(), sock));
        let env = env.clone();
        Self {
            env,
            sock,
            to,
            client,
        }
    }

    async fn ask(&self, seq: u64, range: RangeId, command: Asked) {
        let (client, generation) = (self.client, 1);
        let request = Request {
            client,
            seq,
            command,
        };
        let request = RangedRequest {
            range,
            generation,
            request,
        };
        // A node that is not there gives no answer either.
        let _ = self.sock.send(self.to, request.encode()).await;
    }

    /// The next answer, with the number of its question, if it comes before `until`.
    async fn hear(&self, until: Instant) -> Option<(u64, Reply)> {
        let answer = pin!(self.sock.recv());
        match race(&self.env, answer, pin!(self.env.clock().sleep_until(until))).await {
            Either::Left(Ok((_, bytes))) => {
                let answer = RangedResponse::decode(bytes).ok()?.response;
                Some((answer.seq, answer.reply))
            }
            _ => None,
        }
    }
}

/// Asks for a key about every 100 µs until it is `enough`. A node that goes on reads its connections in the order in
/// which something came for it. So this one is among the first, and what is asked on it later is read with it,
/// before the word of a new leader.
async fn keeps_asking(direct: Arc<Direct>, enough: Arc<AtomicBool>) {
    let mut seq = UNREAD;
    while !enough.load(Ordering::Relaxed) {
        let key = Book::key(0, 0);
        direct.ask(seq, KEYS, Asked::Get { key }).await;
        seq += 1;
        // The system's timers are not that fine.
        let next = direct.env.clock().now() + Duration::from_micros(100);
        while direct.env.clock().now() < next {
            std::hint::spin_loop();
        }
    }
}

/// What one fault did, each time since the load began.
struct Was {
    node: usize,
    led: bool,
    at: Instant,
    back: Instant,
    caught_up: Instant,
    /// What it said to the reads that it was asked while it stood still.
    said: Vec<String>,
}

/// The test's hand on the three nodes.
struct Hand<'a> {
    env: RealEnv,
    nodes: &'a mut [Node],
    book: Shared,
    /// What went wrong but for the order of the answers.
    wrong: Vec<String>,
}

impl Hand<'_> {
    fn now(&self) -> Instant {
        self.env.clock().now()
    }

    /// The node that says of itself that it leads `range`. It asks the others before it says so.
    async fn leads(&self, range: RangeId) -> Option<usize> {
        for (at, node) in self.nodes.iter().enumerate() {
            let direct = Direct::new(&self.env, node.addr).await;
            direct.ask(1, range, Asked::DescribeRange).await;
            let until = self.now() + Duration::from_secs(1);
            if let Some((_, Reply::Outcome(Outcome::Value(Some(_))))) = direct.hear(until).await {
                return Some(at);
            }
        }
        None
    }

    /// Asks for the lead of both ranges for `node` until it has them. Whoever leads brings that node up to
    /// date before it hands over, so then it has caught up.
    async fn catches_up(&mut self, node: usize) -> bool {
        let end = self.now() + MINUTE;
        for range in [META_RANGE, KEYS] {
            loop {
                let leads = self.leads(range).await;
                if leads == Some(node) {
                    break;
                }
                if self.now() > end {
                    let id = node + 1;
                    self.wrong.push(format!(
                        "node {id} has not caught up in {range:?} in a minute"
                    ));
                    return false;
                }
                if let Some(leads) = leads {
                    let direct = Direct::new(&self.env, self.nodes[leads].addr).await;
                    let to = node as u64 + 1;
                    direct.ask(1, range, Asked::Transfer { to }).await;
                    direct.hear(self.now() + Duration::from_secs(1)).await;
                }
                self.env.clock().sleep(Duration::from_millis(20)).await;
            }
        }
        true
    }

    /// Sends the process of `node` a signal.
    fn signal(&self, node: usize, signal: &str) {
        let child = &self.nodes[node].running.as_ref().expect("it runs").0;
        let sent = Command::new("kill")
            .args([signal, &child.id().to_string()])
            .status();
        assert!(sent.expect("kill").success(), "kill {signal}");
    }

    /// No process ends but by the hand of the test.
    fn all_run(&mut self) {
        for (at, node) in self.nodes.iter_mut().enumerate() {
            let child = node.running.as_mut().map(|child| child.0.try_wait());
            if let Some(Ok(Some(how))) = child {
                self.wrong
                    .push(format!("node {} has ended by itself: {how}", at + 1));
                node.running = None;
            }
        }
    }

    /// One fault, until the node is back and has caught up.
    async fn does(&mut self, fault: &Fault) -> Option<Was> {
        self.env.clock().sleep(fault.after).await;
        self.all_run();
        let end = self.now() + MINUTE;
        let leads = loop {
            if let Some(leads) = self.leads(KEYS).await {
                break leads;
            }
            if self.now() > end {
                self.wrong.push("no node leads the keys in a minute".into());
                return None;
            }
            self.env.clock().sleep(Duration::from_millis(20)).await;
        };
        let node = match fault.leads {
            true => leads,
            false => (leads + 1 + fault.other) % 3,
        };
        let at = self.now();
        let mut asked = Vec::new();
        let direct = Arc::new(Direct::new(&self.env, self.nodes[node].addr).await);
        if fault.stops {
            let enough = Arc::new(AtomicBool::new(false));
            self.env
                .spawn("asks", keeps_asking(direct.clone(), enough.clone()));
            self.env.clock().sleep(Duration::from_millis(5)).await;
            self.signal(node, "-STOP");
            enough.store(true, Ordering::Relaxed);
            self.env.clock().sleep_until(at + fault.away).await;
            // The node has these in hand when it goes on, as from a client that stood still with it.
            let keys = self.book.with(|book| {
                let now = |(row, (turn, _)): (usize, &(u64, usize))| Book::key(row, *turn);
                book.rows.iter().enumerate().map(now).collect::<Vec<_>>()
            });
            for (seq, key) in keys.into_iter().enumerate() {
                asked.push((self.now(), key.clone()));
                direct.ask(seq as u64, KEYS, Asked::Get { key }).await;
            }
            self.signal(node, "-CONT");
        } else {
            self.nodes[node].running = None;
            self.env.clock().sleep_until(at + fault.away).await;
            self.nodes[node].running = Some(start(&self.nodes[node].dir));
        }
        let back = self.now();
        let mut said = Vec::new();
        while said.len() < asked.len() {
            let Some((seq, reply)) = direct.hear(back + Duration::from_secs(1)).await else {
                break;
            };
            if seq >= UNREAD {
                continue;
            }
            said.push(format!("{reply:?}"));
            let (call, key) = asked[usize::try_from(seq).expect("its number")].clone();
            if let Reply::Outcome(Outcome::Value(value)) = reply {
                let (process, ret, result) = (100 + node as u64, Some(self.now()), None);
                let op = ClientOp::Get { key };
                let op = Op {
                    process,
                    seq: call.as_nanos(),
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
            at,
            back,
            caught_up: self.now(),
            said,
        })
    }

    /// Reads every key from `node` alone. It gets the lead first, since only a leader answers a read.
    async fn reads_all(&mut self, node: usize) {
        let mut client = client(&self.env, self.nodes, &[node + 1]).await;
        let end = self.now() + MINUTE;
        if !self.catches_up(node).await {
            return;
        }
        for key in self.book.with(|book| book.keys()) {
            loop {
                let op = ClientOp::Get { key: key.clone() };
                let process = 200 + node as u64;
                if self
                    .book
                    .clone()
                    .runs(&self.env, &mut client, process, op)
                    .await
                {
                    break;
                }
                // It may have lost the lead since the last key.
                if self.now() > end || !self.catches_up(node).await {
                    self.wrong
                        .push(format!("node {} does not give {key:?}", node + 1));
                    return;
                }
            }
        }
    }
}

/// What a run has shown.
struct Run {
    began: Instant,
    faults: Vec<Was>,
    ended: Instant,
    read: Instant,
    book: Shared,
    wrong: Vec<String>,
}

/// The load with the faults of `plan`, and at its end each key read from each node.
async fn run(env: RealEnv, nodes: &mut [Node], plan: &Plan) -> Run {
    let book = Shared::default();
    let began = env.clock().now();
    let all = [1, 2, 3];
    for process in 1..=CLIENTS + 3 {
        let own = [usize::try_from(process.saturating_sub(CLIENTS)).expect("small")];
        let client = client(
            &env,
            nodes,
            if process > CLIENTS {
                &own[..]
            } else {
                &all[..]
            },
        )
        .await;
        env.spawn("client", works(env.clone(), client, process, book.clone()));
    }
    let mut hand = Hand {
        env,
        nodes,
        book: book.clone(),
        wrong: Vec::new(),
    };
    let mut faults = Vec::new();
    for fault in &plan.faults {
        match hand.does(fault).await {
            Some(was) => faults.push(was),
            None => break,
        }
    }
    hand.env.clock().sleep(Duration::from_secs(1)).await;
    book.with(|book| book.over = true);
    while book.with(|book| book.ended) < CLIENTS + 3 {
        hand.env.clock().sleep(Duration::from_millis(5)).await;
    }
    let ended = hand.now();
    for node in 0..3 {
        hand.reads_all(node).await;
    }
    hand.all_run();
    let (read, wrong) = (hand.now(), hand.wrong);
    Run {
        began,
        faults,
        ended,
        read,
        book,
        wrong,
    }
}

/// The operations of each key.
fn by_key(ops: &[Op]) -> BTreeMap<Bytes, Vec<Op>> {
    let mut keys = BTreeMap::<Bytes, Vec<Op>>::new();
    for op in ops {
        keys.entry(op.op.key().clone())
            .or_default()
            .push(op.clone());
    }
    keys
}

/// Each key whose operations fit no order, or whose search found no end, with all its operations.
fn judged(ops: &[Op]) -> Vec<String> {
    let mut wrong = Vec::new();
    for mut ops in by_key(ops).into_values() {
        ops.sort_by_key(|op| op.call);
        let history = History {
            ops,
            ..History::default()
        };
        if let Err(violation) = lin::check(&history) {
            let mut text = violation.to_string();
            for op in &history.ops {
                text += &format!(
                    "\n    {}: {:?} {:?}..{:?} -> {:?}",
                    op.process, op.op, op.call, op.ret, op.result
                );
            }
            wrong.push(text);
        }
    }
    wrong
}

/// Three processes and what they stand on.
struct Cluster {
    nodes: Vec<Node>,
    ground: Ground,
}

impl Drop for Cluster {
    /// Where the test fails it keeps the directories, and shows what each node said.
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.ground.0.disable_cleanup(true);
            for (at, node) in self.nodes.iter().enumerate() {
                let (id, log) = (at + 1, node.dir.join("log"));
                eprintln!(
                    "--- the log of node {id}, {}\n{}",
                    log.display(),
                    node.log()
                );
            }
        }
    }
}

#[test]
fn every_answer_of_three_real_nodes_fits_one_order() {
    let named = std::env::var("ANANKE_OUTSIDE_SEED").ok();
    let seed = named.map(|seed| seed.parse().expect("ANANKE_OUTSIDE_SEED is a number"));
    let plan =
        Plan::new(seed.unwrap_or_else(|| RealEnv::run(|env| async move { env.rng().next_u64() })));
    println!("{plan}");
    let (mut nodes, ground) = three("");
    for node in &mut nodes {
        node.running = Some(start(&node.dir));
    }
    let mut cluster = Cluster { nodes, ground };
    let (code, said) = typed(&cluster.nodes[0].dir, &["--patience", "50"]);
    assert_eq!(code, Some(0), "{said}");

    let run = RealEnv::run(|env| run(env, &mut cluster.nodes, &plan));
    let ops = run.book.with(|book| std::mem::take(&mut book.ops));
    let mut wrong = run.wrong;
    for was in &run.faults {
        let first = |since: Instant| {
            let writes = ops.iter().filter(|op| op.op.is_write() && op.call >= since);
            let first = writes.filter_map(|op| op.ret).min();
            first.map(|ret| ret - since)
        };
        println!(
            "node {} (it led: {}) at {:?}: back after {:?}, caught up after {:?} more; a write is answered \
             {:?} after the fault and {:?} after the return; it said {:?}",
            was.node,
            was.led,
            was.at - run.began,
            was.back - was.at,
            was.caught_up - was.back,
            first(was.at),
            first(was.back),
            was.said,
        );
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
    let clock = RealEnv::run(|env| std::future::ready(*env.clock()));
    let begins = clock.now();
    let keys = by_key(&ops);
    let open = |ops: &Vec<Op>| ops.iter().filter(|op| op.ret.is_none()).count();
    wrong.extend(judged(&ops));
    println!(
        "{} operations on {} keys, {} on one at most; {} open, {} on one key at most; not done: {:?}; load {:?}, \
         reads at the end {:?}, judged in {:?}",
        ops.len(),
        keys.len(),
        keys.values().map(Vec::len).max().unwrap_or_default(),
        keys.values().map(open).sum::<usize>(),
        keys.values().map(open).max().unwrap_or_default(),
        run.book.with(|book| std::mem::take(&mut book.not_done)),
        run.ended - run.began,
        run.read - run.ended,
        clock.now() - begins,
    );
    for (at, node) in cluster.nodes.iter().enumerate() {
        let log = node.log();
        println!(
            "the log of node {} has {} lines",
            at + 1,
            log.lines().count()
        );
        let panics = log.lines().filter(|line| line.contains("panicked"));
        wrong.extend(panics.map(|line| format!("a panic in the log of node {}: {line}", at + 1)));
    }
    if !wrong.is_empty() {
        let history = cluster.nodes[0].dir.with_file_name("history");
        let all: String = ops.iter().map(|op| format!("{op:?}\n")).collect();
        write(&history, all);
        panic!(
            "{plan}\n{}\nthe history: {}",
            wrong.join("\n"),
            history.display()
        );
    }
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
