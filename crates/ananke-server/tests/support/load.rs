//! Three nodes as processes under load, and the judge of what they answer (D-325, D-333).
//!
//! The simulator runs the code of a node on a clock, a network and a disk of its own. Here they are the real
//! ones. The clients write, read and delete a few keys at the same time, and each key's answers have to fit
//! one order of all its operations (`sim/lin.rs`).
//!
//! Nothing closes an operation whose end nobody knows, as the trace does in the simulator. So it stays open
//! to the end of the history, and the clients go on with a new key. A write that is *not done* is left out: no
//! other write has its value, so a read that gives it fits no order.

use std::collections::BTreeMap;
use std::fmt;
use std::net::SocketAddr;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::pin;
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;

use ananke_client::{Client, ClientConfig, Failed};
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

use crate::support::{KEYS, start, typed, wait, write};
use crate::three::{Ground, Node};

/// The clients that know all three nodes. Each node has one more that knows nobody else, so a node that led
/// before it stood still is asked as soon as it goes on.
pub const CLIENTS: u64 = 6;

/// How many keys are in use at one time.
pub const AT_ONCE: usize = 3;

/// After how many operations the clients go on with a new key. The search of the checker grows with them.
pub const EACH: usize = 100;

/// How long an operation may take. A write that was on its way to a node that is killed waits so long for its
/// answer, and the client does nothing else.
pub const PATIENCE: Duration = Duration::from_secs(3);

/// For how long the test waits for what a cluster does by itself. It is far more than any of it takes.
pub const MINUTE: Duration = Duration::from_secs(60);

/// A plan's numbers, which come from its seed alone (SplitMix64).
pub struct Draws(pub u64);

impl Draws {
    pub fn draw(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    pub fn below(&mut self, bound: usize) -> usize {
        usize::try_from(self.draw() % bound as u64).expect("below a length")
    }

    pub fn millis(&mut self, least: u64, most: u64) -> Duration {
        Duration::from_millis(least + self.draw() % (most - least + 1))
    }
}

/// What the clients share: the keys in use, and the operations that have ended.
#[derive(Default)]
pub struct Book {
    /// For each key in use, which one it is in its row, and how many operations it has had.
    pub rows: [(u64, usize); AT_ONCE],
    pub ops: Vec<Op>,
    not_done: BTreeMap<String, usize>,
    /// How many questions by hand had a value for an answer during the load, and how many of these came late.
    by_hand: usize,
    late: usize,
    /// How many tasks of the test have panicked.
    panicked: u64,
    /// The values that were written.
    values: u64,
    /// How many keys were written once alone, by hand.
    once: u64,
    /// The load is over, and so many clients have ended.
    over: bool,
    ended: u64,
}

impl Book {
    pub fn key(row: usize, turn: u64) -> Bytes {
        format!("key-{row}-{turn}").into()
    }

    /// The next operation of a client, by a number that was drawn.
    pub fn next(&mut self, drawn: u64) -> ClientOp {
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

    /// A write to a key that nobody else writes.
    pub fn once(&mut self) -> (Bytes, Bytes) {
        (self.once, self.values) = (self.once + 1, self.values + 1);
        let key = format!("once-{}", self.once);
        (key.into(), format!("v{}", self.values).into())
    }

    /// A key in use, by a number that was drawn. The question counts like an operation of a client.
    pub fn in_use(&mut self, drawn: u64) -> Bytes {
        let row = Draws(drawn).below(AT_ONCE);
        let (turn, begun) = &mut self.rows[row];
        *begun += 1;
        Self::key(row, *turn)
    }

    /// Writes down how an operation ended.
    pub fn ends(&mut self, op: Op, ended: Result<ClientResult, Failed>) {
        let (ret, result) = match ended {
            Ok(result) => (op.ret, Some(result)),
            Err(Failed::NotDone(why)) => {
                *self.not_done.entry(format!("{why:?}")).or_default() += 1;
                return;
            }
            // It may still happen. So the clients leave the key, and only reads come to it later.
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

    /// Every key that was in use or written by hand.
    pub fn keys(&self) -> Vec<Bytes> {
        let row = |(row, (turn, _)): (usize, &(u64, usize))| {
            (0..=*turn).map(move |turn| Self::key(row, turn))
        };
        let once = (1..=self.once).map(|nth| format!("once-{nth}").into());
        let in_use = self.rows.iter().enumerate().flat_map(row);
        in_use.chain(once).collect()
    }
}

/// The book, which the clients of one run share.
#[derive(Clone, Default)]
pub struct Shared(Arc<Mutex<Book>>);

impl Shared {
    pub fn with<T>(&self, does: impl FnOnce(&mut Book) -> T) -> T {
        does(&mut self.0.lock().unwrap_or_else(PoisonError::into_inner))
    }

    /// Runs `op` by `client`, and writes down how it ended.
    pub async fn runs(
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
pub async fn works(env: RealEnv, mut client: Client<RealEnv>, process: u64, book: Shared) {
    while let Some(op) = book.with(|book| (!book.over).then(|| book.next(env.rng().next_u64()))) {
        book.runs(&env, &mut client, process, op).await;
    }
    book.with(|book| book.ended += 1);
}

/// A client of the nodes `ids`.
pub async fn client(env: &RealEnv, nodes: &[Node], ids: &[usize]) -> Client<RealEnv> {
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
pub struct Direct {
    pub env: RealEnv,
    sock: Named<RealEnv>,
    to: SocketAddr,
    client: u64,
    /// The number of the last question. Each one has a higher number than the one before.
    last: AtomicU64,
}

impl Direct {
    pub async fn new(env: &RealEnv, to: SocketAddr) -> Self {
        let any = "127.0.0.1:0".parse().expect("an address");
        let sock = env.net().bind(any).await.expect("a socket");
        let (client, sock) = (env.rng().next_u64() >> 3, Named::client(env.clone(), sock));
        let env = env.clone();
        Self {
            env,
            sock,
            to,
            client,
            last: AtomicU64::new(0),
        }
    }

    /// Asks it, and gives the number of the question.
    pub async fn ask(&self, range: RangeId, command: Asked) -> u64 {
        let seq = 1 + self.last.fetch_add(1, Ordering::Relaxed);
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
        seq
    }

    /// The next answer, with the number of its question, if it comes before `until`.
    pub async fn hear(&self, until: Instant) -> Option<(u64, Reply)> {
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

/// Runs a task of the test. Where one panics the environment ends the process, and the three nodes would go on
/// without anybody to end them. So the panic ends here. The run goes on to its end, and is red.
pub async fn caught(book: Shared, task: impl Future<Output = ()>) {
    let mut task = pin!(task);
    let polls = |context: &mut Context<'_>| match catch_unwind(AssertUnwindSafe(|| {
        task.as_mut().poll(context)
    })) {
        Ok(polled) => polled.map(|()| true),
        Err(_) => Poll::Ready(false),
    };
    if !std::future::poll_fn(polls).await {
        book.with(|book| book.panicked += 1);
    }
}

/// Asks one node by hand for the keys in use, all the time. The library asks only a node that it takes for the leader.
/// One that does not lead lets a `get` run out, and any value that it gives has to fit like every other answer.
pub async fn asks_one(env: RealEnv, to: SocketAddr, process: u64, book: Shared) {
    let direct = Direct::new(&env, to).await;
    // What has no answer yet. An answer that comes after the next question is judged too: its question ends then.
    let mut open = BTreeMap::new();
    while let Some(key) = book.with(|book| (!book.over).then(|| book.in_use(env.rng().next_u64())))
    {
        let call = env.clock().now();
        let asked = direct.ask(KEYS, Asked::Get { key: key.clone() }).await;
        open.insert(asked, (call, key));
        while let Some((seq, reply)) = direct.hear(call + Duration::from_millis(20)).await {
            let Some((call, key)) = open.remove(&seq) else {
                continue;
            };
            if let Reply::Outcome(Outcome::Value(value)) = reply {
                let op = Op {
                    process,
                    seq: call.as_nanos(),
                    call,
                    ret: Some(env.clock().now()),
                    op: ClientOp::Get { key },
                    result: None,
                };
                book.with(|book| {
                    book.by_hand += 1;
                    book.late += usize::from(seq != asked);
                    book.ends(op, Ok(ClientResult::Value(value)));
                });
            }
            if seq == asked {
                break;
            }
        }
        env.clock().sleep(Duration::from_millis(5)).await;
    }
    book.with(|book| book.ended += 1);
}

/// The operations of each key.
pub fn by_key(ops: &[Op]) -> BTreeMap<Bytes, Vec<Op>> {
    let mut keys = BTreeMap::<Bytes, Vec<Op>>::new();
    for op in ops {
        keys.entry(op.op.key().clone())
            .or_default()
            .push(op.clone());
    }
    keys
}

/// Each key whose operations fit no order, or whose search found no end, with all its operations.
pub fn judged(ops: &[Op]) -> Vec<String> {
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
pub struct Cluster {
    pub nodes: Vec<Node>,
    pub ground: Ground,
}

impl Cluster {
    /// Starts `nodes`, which have empty disks, and founds their cluster. Each is a member then.
    pub fn founded(mut nodes: Vec<Node>, ground: Ground) -> Self {
        for node in &mut nodes {
            node.running = Some(start(&node.dir));
        }
        let cluster = Self { nodes, ground };
        let (code, said) = typed(&cluster.nodes[0].dir, &["--patience", "50"]);
        assert_eq!(code, Some(0), "{said}");
        // `init` ends once node 1 is a member. The two others are joining then, and wait for node 1 if it is away.
        for node in &cluster.nodes {
            let member = || node.log().contains("is a member of cluster ");
            wait("each node is a member", member);
        }
        cluster
    }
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

/// The test's hand on the three nodes.
pub struct Hand<'a> {
    pub env: RealEnv,
    pub nodes: &'a mut [Node],
    pub book: Shared,
    /// What went wrong but for the order of the answers.
    pub wrong: Vec<String>,
    began: Instant,
}

impl<'a> Hand<'a> {
    /// The load on `nodes` begins.
    pub async fn begins(env: RealEnv, nodes: &'a mut [Node]) -> Self {
        let book = Shared::default();
        let began = env.clock().now();
        let all = [1, 2, 3];
        for process in 1..=CLIENTS + 3 {
            let own = [usize::try_from(process.saturating_sub(CLIENTS)).expect("small")];
            let ids = if process > CLIENTS {
                &own[..]
            } else {
                &all[..]
            };
            let client = client(&env, nodes, ids).await;
            let works = works(env.clone(), client, process, book.clone());
            env.spawn("client", caught(book.clone(), works));
        }
        for (at, node) in nodes.iter().enumerate() {
            let asks = asks_one(env.clone(), node.addr, 300 + at as u64, book.clone());
            env.spawn("asks one", caught(book.clone(), asks));
        }
        let wrong = Vec::new();
        Self {
            env,
            nodes,
            book,
            wrong,
            began,
        }
    }

    /// The load is over. Then each key is read from each node.
    pub async fn ends(mut self) -> Load {
        self.env.clock().sleep(Duration::from_secs(1)).await;
        let book = self.book.clone();
        book.with(|book| book.over = true);
        while book.with(|book| book.ended + book.panicked) < CLIENTS + 6 {
            self.env.clock().sleep(Duration::from_millis(5)).await;
        }
        let ended = self.now();
        for node in 0..3 {
            self.reads_all(node).await;
        }
        self.all_run();
        let panicked = book.with(|book| book.panicked);
        if panicked > 0 {
            self.wrong.push(format!(
                "tasks of the test that have panicked: {panicked}. What they had begun may be missing in the history, \
                 so a key that fits no order need not be a fault of the nodes"
            ));
        }
        Load {
            began: self.began,
            ended,
            read: self.now(),
            ops: book.with(|book| std::mem::take(&mut book.ops)),
            book,
            wrong: self.wrong,
        }
    }

    pub fn now(&self) -> Instant {
        self.env.clock().now()
    }

    /// The node that says of itself that it leads `range`. It asks the others before it says so.
    pub async fn leads(&self, range: RangeId) -> Option<usize> {
        for (at, node) in self.nodes.iter().enumerate() {
            let direct = Direct::new(&self.env, node.addr).await;
            direct.ask(range, Asked::DescribeRange).await;
            let until = self.now() + Duration::from_secs(1);
            if let Some((_, Reply::Outcome(Outcome::Value(Some(_))))) = direct.hear(until).await {
                return Some(at);
            }
        }
        None
    }

    /// The node that leads the keys, once there is one. Where nobody does in a minute it writes that down.
    pub async fn leader(&mut self) -> Option<usize> {
        let end = self.now() + MINUTE;
        loop {
            if let Some(leads) = self.leads(KEYS).await {
                return Some(leads);
            }
            if self.now() > end {
                self.wrong.push("no node leads the keys in a minute".into());
                return None;
            }
            self.env.clock().sleep(Duration::from_millis(20)).await;
        }
    }

    /// Asks for the lead of both ranges for `node` until it has them. Whoever leads brings that node up to
    /// date before it hands over, so then it has caught up.
    pub async fn catches_up(&mut self, node: usize) -> bool {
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
                    direct.ask(range, Asked::Transfer { to }).await;
                    direct.hear(self.now() + Duration::from_secs(1)).await;
                }
                self.env.clock().sleep(Duration::from_millis(20)).await;
            }
        }
        true
    }

    /// The number of the process of `node`.
    pub fn process(&self, node: usize) -> String {
        let child = &self.nodes[node].running.as_ref().expect("it runs").0;
        child.id().to_string()
    }

    /// Sends the process of `node` a signal.
    pub fn signal(&self, node: usize, signal: &str) {
        let sent = Command::new("kill")
            .args([signal, &self.process(node)])
            .status();
        assert!(sent.expect("kill").success(), "kill {signal}");
    }

    /// No process ends but by the hand of the test. Gives whether that is so, and writes down the ones that did.
    pub fn all_run(&mut self) -> bool {
        let mut all = true;
        for (at, node) in self.nodes.iter_mut().enumerate() {
            let child = node.running.as_mut().map(|child| child.0.try_wait());
            if let Some(Ok(Some(how))) = child {
                self.wrong
                    .push(format!("node {} has ended by itself: {how}", at + 1));
                node.running = None;
                all = false;
            }
        }
        all
    }

    /// Kills `node`. If it has ended by itself before, this writes it down: nobody can see it afterwards.
    pub fn kills(&mut self, node: usize) {
        self.all_run();
        self.nodes[node].running = None;
    }

    /// Reads every key from `node` alone. It gets the lead first, since only a leader answers a read.
    async fn reads_all(&mut self, node: usize) {
        // It has ended by itself, and that is written down.
        if self.nodes[node].running.is_none() {
            return;
        }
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

/// What the load has shown.
pub struct Load {
    pub began: Instant,
    ended: Instant,
    read: Instant,
    /// The operations that have ended.
    pub ops: Vec<Op>,
    book: Shared,
    pub wrong: Vec<String>,
}

impl Load {
    /// How long after `since` the first write is answered of those that began then.
    pub fn first_write(&self, since: Instant) -> Option<Duration> {
        let began = |op: &&Op| op.op.is_write() && op.call >= since;
        let ends = self.ops.iter().filter(began).filter_map(|op| op.ret);
        ends.min().map(|ret| ret - since)
    }

    /// Judges the answers and says what the load was. It panics with the `plan` and all that was wrong.
    pub fn holds(self, cluster: &Cluster, plan: &dyn fmt::Display) {
        let (ops, mut wrong) = (self.ops, self.wrong);
        let clock = RealEnv::run(|env| std::future::ready(*env.clock()));
        let begins = clock.now();
        let keys = by_key(&ops);
        let open = |ops: &Vec<Op>| ops.iter().filter(|op| op.ret.is_none()).count();
        wrong.extend(judged(&ops));
        let (by_hand, late) = self.book.with(|book| (book.by_hand, book.late));
        println!(
            "{by_hand} questions by hand had a value during the load, {late} of them after the next question"
        );
        println!(
            "{} operations on {} keys, {} on one at most; {} open, {} on one key at most; not done: {:?}; load {:?}, \
             reads at the end {:?}, judged in {:?}",
            ops.len(),
            keys.len(),
            keys.values().map(Vec::len).max().unwrap_or_default(),
            keys.values().map(open).sum::<usize>(),
            keys.values().map(open).max().unwrap_or_default(),
            self.book.with(|book| std::mem::take(&mut book.not_done)),
            self.ended - self.began,
            self.read - self.ended,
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
            wrong.extend(
                panics.map(|line| format!("a panic in the log of node {}: {line}", at + 1)),
            );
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
}
