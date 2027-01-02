//! A client of ananke: [`Client::get`], [`Client::put`] and [`Client::delete`].
//!
//! **A write is never sent again after a silence.** Its request can have arrived and only the answer be
//! lost, or it can arrive late, and nothing in a node tells the second request from the first once another
//! server leads. So a write that has been sent and has no answer ends as [`Failed::Unknown`]. A read
//! changes nothing, and goes on to the next server.
//!
//! What keeps such an end rare is that nothing is sent to a server that may be dead: a server gets an
//! operation only if it has answered as the leader of the range within the last [`FRESH`]. Otherwise the
//! client asks first who leads, which changes nothing either. A write that finds no leader has not been
//! sent, and ends as [`Failed::NotDone`].
//!
//! Which answers count, and when a write may take a new number, are the rules of
//! [`ananke_shard::once`]. A client takes the careful side of them: where a refusal does not say for good
//! that the write will never take effect, it sends nothing more and waits for the outcome.
//!
//! **What a node says of itself is no outcome.** One that is no member yet, or of another cluster, has not
//! taken this copy of the request, and it knows nothing of a copy that went elsewhere, or that came there
//! before its disk was a new one. So a question goes on to the next server, and a write that was sent stays
//! open. The client had asked who leads before, so it meets this only where a leader has lost its disk in
//! between.
//!
//! The client asks its [`Environment`] for time, randomness and sockets, as a node does, so the simulator
//! runs this code (`sim/client.rs`).
// D-300

use std::collections::BTreeMap;
use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::num::NonZeroU64;
use std::pin::pin;
use std::time::Duration;

use ananke_env::{
    ClientOp, ClientResult, Clock, Either, Environment, Instant, Network, Rng, Socket, TraceEvent,
    race,
};
use ananke_raft::apply::{Command, Outcome, SplitRefusal, user_key};
use ananke_raft::client::{Reply, Request};
use ananke_raft::types::ServerId;
use ananke_shard::client::{
    Cache, MAX_KEY_LEN, MAX_VALUE_LEN, REFUSED_WAIT, RangedRequest, RangedResponse, is_too_large,
};
use ananke_shard::descriptor::{FIRST_GENERATION, RangeDescriptor};
use ananke_shard::identity::Named;
use ananke_shard::once::{self, Sends};
use ananke_shard::range::RangeId;
use ananke_shard::system::META_RANGE;
use bytes::Bytes;

/// How long an operation may take if [`ClientConfig::patience`] says nothing else. A range whose leader has
/// died has another one after one to two seconds, so this is time for more than one election.
pub const PATIENCE: Duration = Duration::from_secs(10);

/// How long a question that changes nothing waits for its answer before the next server is asked. A node
/// answers within milliseconds. It takes longer only where its one thread is at a long step.
pub const TRY: Duration = Duration::from_millis(500);

/// For how long a server that has answered as the leader is taken for alive. No range has another leader
/// sooner after the death of the one that it had, since an election begins after a second of silence.
pub const FRESH: Duration = Duration::from_secs(1);

/// The client, and a known-buggy one for the tests.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Variant {
    /// The one that ships.
    #[default]
    Correct,
    /// **Known buggy.** It takes a silence of [`TRY`] for a lost request, and sends the write again under a
    /// new number, as somebody does who calls the program a second time.
    WritesAgain,
}

/// What a client is made of.
#[derive(Clone, Debug)]
pub struct ClientConfig {
    /// The address that it binds. A node answers to it, so the nodes have to reach it. On a real network
    /// [`NO_ADDRESS`](ananke_env::NO_ADDRESS) is what a client needs: it listens nowhere, and the nodes answer
    /// on the connections that it has made to them, so nobody has to reach it.
    pub bind: SocketAddr,
    /// The nodes that it can ask, each with the address that it listens on.
    pub servers: Vec<(ServerId, SocketAddr)>,
    /// How long one operation may take, its questions included.
    pub patience: Duration,
    /// Whether the nodes know who they are, as those of `ananke-server node` do. Such a node hears only
    /// packets with a head, and a node of before only those without one ([`Named`]).
    // D-308
    pub named: bool,
    /// The number of the nodes' cluster, for a client whose nodes know who they are. Its first packet names
    /// it, and a node of another cluster does nothing. `None` goes by the cluster of the first answer.
    // D-311
    pub cluster: Option<NonZeroU64>,
    /// [`Variant::Correct`], but in a test.
    pub variant: Variant,
}

impl ClientConfig {
    /// A client of `servers`, which do not know who they are.
    #[must_use]
    pub fn new(bind: SocketAddr, servers: Vec<(ServerId, SocketAddr)>) -> Self {
        Self {
            bind,
            servers,
            patience: PATIENCE,
            named: false,
            cluster: None,
            variant: Variant::Correct,
        }
    }
}

/// Why an operation did not end well.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Failed {
    /// It has not happened, and it will not.
    NotDone(Reason),
    /// A write was sent and has no answer. It can have happened, and it can still happen. Nobody but the
    /// caller knows whether a second one does harm, so the client does not send it (ananke#21).
    Unknown,
}

/// Why an operation has not happened and will not.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reason {
    /// No server answered as the leader of the key's range in time. A write has not been sent.
    NoLeader,
    /// As [`Reason::NoLeader`], and the last server that refused is no member of a cluster yet.
    NoMemberYet,
    /// As [`Reason::NoLeader`], and a server that was asked is of another cluster than the one that answered
    /// first.
    AnotherCluster,
    /// The cluster has no range for the key.
    NoRange,
    /// The key or the value is longer than a node takes.
    TooLarge,
    /// The leader refused it.
    Refused(SplitRefusal),
}

impl fmt::Display for Failed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let reason = match self {
            Failed::Unknown => {
                return f.write_str(
                    "unknown: the write was sent and has no answer. It can have happened, and it can still \
                     happen. Read the key before you write again: a second write can happen after the first \
                     one, also over a value that somebody else wrote meanwhile",
                );
            }
            Failed::NotDone(reason) => reason,
        };
        match reason {
            Reason::NoLeader => f.write_str("not done: no server answered as the leader in time"),
            Reason::NoMemberYet => f.write_str(
                "not done: the node that was asked is in no cluster yet. `ananke-server init` founds one",
            ),
            Reason::AnotherCluster => f.write_str(
                "not done: a node belongs to another cluster than the node that answered first, or \
                 than the one of --cluster. Look at the addresses",
            ),
            Reason::NoRange => f.write_str("not done: the cluster has no range for this key"),
            Reason::TooLarge => write!(
                f,
                "not done: a key has at most {MAX_KEY_LEN} bytes and a value {MAX_VALUE_LEN}"
            ),
            Reason::Refused(why) => write!(f, "not done: the leader refused it: {why:?}"),
        }
    }
}

impl std::error::Error for Failed {}

/// A client. It does one operation at a time.
pub struct Client<E: Environment> {
    env: E,
    sock: Named<E>,
    servers: Vec<(ServerId, SocketAddr)>,
    patience: Duration,
    variant: Variant,
    /// Its number, and the number of its last request. An operation that ends as unknown takes the client's
    /// number with it: the next one belongs to a new client, so nothing late can be taken for its answer.
    client: u64,
    last: u64,
    /// What it knows of the ranges.
    cache: Cache,
    /// The server that last answered as the leader of a range, and when.
    leads: BTreeMap<RangeId, (ServerId, Instant)>,
    /// Whose turn it is where nobody has said who leads.
    turn: usize,
}

/// What a request asks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Asks {
    /// Who leads the range. The leader answers with the range's descriptor, another replica names it.
    Leader,
    /// Which range has the key. Only the leader of the meta range answers.
    Place,
    /// The operation.
    Operation,
}

impl<E: Environment> Client<E> {
    /// A client with a socket of its own.
    ///
    /// # Errors
    ///
    /// The bind, or [`io::ErrorKind::InvalidInput`] without a server to ask.
    pub async fn new(env: E, config: ClientConfig) -> io::Result<Self> {
        let ClientConfig {
            bind,
            servers,
            patience,
            named,
            cluster,
            variant,
        } = config;
        if servers.is_empty() {
            let none = "a client needs a server to ask";
            return Err(io::Error::new(io::ErrorKind::InvalidInput, none));
        }
        let sock = env.net().bind(bind).await?;
        let sock = if named {
            Named::client_of(env.clone(), sock, cluster)
        } else {
            Named::plain(env.clone(), sock)
        };
        let client = client_number(&env);
        // The first turn is drawn, so that clients that start together do not all ask the same server.
        let turn = env.rng().below(servers.len() as u64);
        Ok(Self {
            env,
            sock,
            patience,
            variant,
            client,
            last: 0,
            cache: Cache::new(),
            leads: BTreeMap::new(),
            turn: usize::try_from(turn).expect("below a length"),
            servers,
        })
    }

    /// The value of `key`, or none if it has none.
    ///
    /// # Errors
    ///
    /// [`Failed::NotDone`]. A read is never unknown.
    pub async fn get(&mut self, key: Bytes) -> Result<Option<Bytes>, Failed> {
        match self.operate(ClientOp::Get { key }).await? {
            Outcome::Value(value) => Ok(value),
            _ => Err(Failed::NotDone(Reason::NoLeader)),
        }
    }

    /// Writes `value` under `key`.
    ///
    /// # Errors
    ///
    /// [`Failed::NotDone`] if it has not happened and will not, [`Failed::Unknown`] if nobody can say.
    pub async fn put(&mut self, key: Bytes, value: Bytes) -> Result<(), Failed> {
        self.operate(ClientOp::Put { key, value }).await.map(drop)
    }

    /// Deletes `key`. It is done as well where the key had no value.
    ///
    /// # Errors
    ///
    /// As for [`Client::put`].
    pub async fn delete(&mut self, key: Bytes) -> Result<(), Failed> {
        self.operate(ClientOp::Delete { key }).await.map(drop)
    }

    /// One operation, from its first question to its end.
    async fn operate(&mut self, op: ClientOp) -> Result<Outcome, Failed> {
        let command = command(&op);
        if is_too_large(&command) {
            return Err(Failed::NotDone(Reason::TooLarge));
        }
        let invoked = self.number();
        self.env.trace(TraceEvent::ClientInvoke {
            client: self.client,
            seq: invoked,
            op: op.clone(),
        });
        let ended = self.ask_until_done(&op, &command, invoked).await;
        match &ended {
            Ok(outcome) => {
                if let Some(result) = result_of(outcome) {
                    self.env.trace(TraceEvent::ClientReturn {
                        client: self.client,
                        seq: invoked,
                        result,
                    });
                }
            }
            Err(Failed::Unknown) => self.client = client_number(&self.env),
            Err(Failed::NotDone(_)) => {}
        }
        ended
    }

    /// Sends one request after another, each once the one before has its answer or has waited long enough,
    /// until the operation has ended.
    async fn ask_until_done(
        &mut self,
        op: &ClientOp,
        command: &Command,
        invoked: u64,
    ) -> Result<Outcome, Failed> {
        let encoded = user_key(op.key());
        let deadline = self.env.clock().now() + self.patience;
        // The write's number. It keeps it until a refusal says that no copy of it can take effect any more.
        // `sends` has the servers that it went to under this number, and `named` its range's generation there.
        let mut write = invoked;
        let mut sends = Sends::default();
        let mut named = 0;
        // Whether a write that was sent can still take effect, as far as the client knows.
        let mut open = false;
        // Whether a server refused what the cache says of the key, so that the meta range is asked.
        let mut moved = false;
        let mut leader = None;
        let mut refusals = 0;
        // Why the operation is not done if it ends now: what the last refusal says. But a server of another
        // cluster stays the reason, since nobody but a person corrects an address.
        let mut why = Reason::NoLeader;
        loop {
            // The first refusal is followed at once. Servers that send the client to each other get a pause.
            if refusals > 1 {
                let pause = self.env.clock().now() + REFUSED_WAIT;
                self.env.clock().sleep_until(pause.min(deadline)).await;
            }
            let now = self.env.clock().now();
            if now >= deadline {
                return Err(ended_early(open, why));
            }
            let at = self.cache.lookup(&encoded);
            let (range, generation, asks) = match at.map(|at| (at.range, at.generation)) {
                Some((range, generation)) if !moved => (range, generation, Asks::Operation),
                _ => (META_RANGE, FIRST_GENERATION, Asks::Place),
            };
            let (to, asks) = match self.leads.get(&range).copied() {
                Some((leads, heard)) if now - heard < FRESH => (leads, asks),
                _ => (leader.take().unwrap_or_else(|| self.next()), Asks::Leader),
            };
            let writes = asks == Asks::Operation && op.is_write();
            let seq = if writes { write } else { self.number() };
            if asks == Asks::Operation {
                self.env.trace(TraceEvent::ClientSend {
                    client: self.client,
                    seq,
                    range: range.get(),
                    generation,
                    to: to.0,
                    invoked,
                });
            }
            if writes {
                sends.sent(write, to.0);
                named = generation.max(named);
                open = true;
            }
            let asked = match asks {
                Asks::Leader => Command::DescribeRange,
                Asks::Place => Command::Lookup {
                    key: op.key().clone(),
                },
                Asks::Operation => command.clone(),
            };
            self.send(to, range, generation, seq, asked).await;
            let until = match self.variant {
                Variant::Correct if writes => deadline,
                _ => deadline.min(now + TRY),
            };
            let late = open.then_some(write);
            let reply = self.hear(Some((seq, to, range)), late, until).await;
            if let Some(says) = reply.as_ref().and_then(|(_, reply)| of_itself(reply)) {
                refusals += 1;
                if why != Reason::AnotherCluster {
                    why = says;
                }
                // It leads nothing, whatever it led before.
                self.leads.retain(|_, (leads, _)| *leads != to);
                if writes {
                    return self.outcome_until(write, deadline).await;
                }
                continue;
            }
            let reply = match reply {
                // The outcome of the write counts also where the client has gone on to ask who leads.
                Some((of, Reply::Outcome(outcome))) if late == Some(of) => {
                    return outcome_of(outcome);
                }
                Some((_, reply)) => reply,
                None => {
                    self.leads.remove(&range);
                    refusals = 0;
                    if writes && self.variant == Variant::WritesAgain {
                        write = self.number();
                    }
                    continue;
                }
            };
            let heard = self.env.clock().now();
            if why != Reason::AnotherCluster {
                why = Reason::NoLeader;
            }
            match reply {
                Reply::Outcome(Outcome::Value(value)) if asks == Asks::Operation => {
                    self.leads.insert(range, (to, heard));
                    return Ok(Outcome::Value(value));
                }
                Reply::Outcome(Outcome::Value(None)) if asks == Asks::Place => {
                    return Err(ended_early(open, Reason::NoRange));
                }
                Reply::Outcome(Outcome::Value(Some(descriptor))) => {
                    refusals = 0;
                    self.leads.insert(range, (to, heard));
                    if let Ok(descriptor) = RangeDescriptor::decode(descriptor) {
                        self.cache.learn(&descriptor);
                    }
                    moved &= asks != Asks::Place;
                }
                Reply::Outcome(_) => refusals += 1,
                Reply::NotLeader { leader: known } => {
                    refusals += 1;
                    self.leads.remove(&range);
                    // One that names itself has another server's address here, so the next one is asked.
                    leader = known.filter(|id| *id != to && self.address(*id).is_some());
                }
                Reply::RangeMismatch { descriptors } => {
                    refusals += 1;
                    self.leads.remove(&range);
                    moved = true;
                    let refusal: Vec<RangeDescriptor> = descriptors
                        .into_iter()
                        .filter_map(|bytes| RangeDescriptor::decode(bytes).ok())
                        .collect();
                    for descriptor in &refusal {
                        self.cache.learn(descriptor);
                    }
                    if asks == Asks::Operation {
                        self.env.trace(TraceEvent::ClientMismatch {
                            client: self.client,
                            seq,
                            descriptors: refusal
                                .iter()
                                .map(|d| {
                                    (d.range.get(), d.generation, d.start.clone(), d.end.clone())
                                })
                                .collect(),
                        });
                    }
                    if writes {
                        if once::is_final(&refusal, range, named, &encoded)
                            && sends.all_went_to(to.0)
                        {
                            // No copy of it takes effect any more, so it goes on as a new write.
                            write = self.number();
                            named = 0;
                            open = false;
                        } else {
                            return self.outcome_until(write, deadline).await;
                        }
                    }
                }
            }
        }
    }

    /// The end of a write that can still take effect. Nothing more is sent, and its outcome can come.
    async fn outcome_until(&self, write: u64, deadline: Instant) -> Result<Outcome, Failed> {
        match self.hear(None, Some(write), deadline).await {
            Some((_, Reply::Outcome(outcome))) => outcome_of(outcome),
            _ => Err(Failed::Unknown),
        }
    }

    /// The first answer until `until` that counts: one to `request`, which is its number, the server that it
    /// went to and the range that it named, or the outcome of the write `late` from any server.
    ///
    /// What a node says of itself ([`of_itself`]) is no such outcome. It counts only as the answer to
    /// `request`, from the server that was asked.
    async fn hear(
        &self,
        request: Option<(u64, ServerId, RangeId)>,
        late: Option<u64>,
        until: Instant,
    ) -> Option<(u64, Reply)> {
        loop {
            let recv = pin!(self.sock.recv());
            let timer = pin!(self.env.clock().sleep_until(until));
            match race(&self.env, recv, timer).await {
                Either::Left(Ok((from, bytes))) => {
                    let Ok(RangedResponse { range, response }) = RangedResponse::decode(bytes)
                    else {
                        continue;
                    };
                    if response.client != self.client {
                        continue;
                    }
                    let of_itself = of_itself(&response.reply).is_some();
                    let counts = request.is_some_and(|(seq, to, named)| {
                        let from_target = self.address(to) == Some(from);
                        response.seq == seq
                            && once::counts(&response.reply, from_target, range == named)
                            && (from_target || !of_itself)
                    });
                    let late = late == Some(response.seq)
                        && matches!(response.reply, Reply::Outcome(_))
                        && !of_itself;
                    if counts || late {
                        return Some((response.seq, response.reply));
                    }
                }
                // The socket has closed, and nothing comes any more. A silence takes its time all the same.
                Either::Left(Err(_)) => {
                    self.env.clock().sleep_until(until).await;
                    return None;
                }
                Either::Right(()) => return None,
            }
        }
    }

    async fn send(
        &self,
        to: ServerId,
        range: RangeId,
        generation: u64,
        seq: u64,
        command: Command,
    ) {
        let request = Request {
            client: self.client,
            seq,
            command,
        };
        let request = RangedRequest {
            range,
            generation,
            request,
        };
        if let Some(addr) = self.address(to) {
            // It fails only for a message above a frame, and `is_too_large` lets none of those through.
            let _ = self.sock.send(addr, request.encode()).await;
        }
    }

    fn address(&self, id: ServerId) -> Option<SocketAddr> {
        let server = self.servers.iter().find(|(server, _)| *server == id);
        server.map(|(_, addr)| *addr)
    }

    /// The next server in turn.
    fn next(&mut self) -> ServerId {
        self.turn = (self.turn + 1) % self.servers.len();
        self.servers[self.turn].0
    }

    /// A number that no request of this client had.
    fn number(&mut self) -> u64 {
        self.last += 1;
        self.last
    }
}

/// A number for a client. The three highest bits say which of a node's own tasks asks, so it has none of them.
fn client_number<E: Environment>(env: &E) -> u64 {
    env.rng().next_u64() >> 3
}

/// What a node says of itself where it refuses a request in place of the range's leader.
// D-308, D-310
fn of_itself(reply: &Reply) -> Option<Reason> {
    match reply {
        Reply::Outcome(Outcome::Refused(SplitRefusal::NoMemberYet)) => Some(Reason::NoMemberYet),
        Reply::Outcome(Outcome::Refused(SplitRefusal::AnotherCluster)) => {
            Some(Reason::AnotherCluster)
        }
        _ => None,
    }
}

fn command(op: &ClientOp) -> Command {
    match op.clone() {
        ClientOp::Put { key, value } => Command::Put { key, value },
        ClientOp::Get { key } => Command::Get { key },
        ClientOp::Delete { key } => Command::Delete { key },
        ClientOp::Cas { key, expect, value } => Command::Cas { key, expect, value },
    }
}

/// How an operation ends that got no outcome.
fn ended_early(open: bool, reason: Reason) -> Failed {
    if open {
        Failed::Unknown
    } else {
        Failed::NotDone(reason)
    }
}

/// What the outcome of a write says. A node refuses one that is too large before any replica sees it, and so
/// does every other node.
fn outcome_of(outcome: Outcome) -> Result<Outcome, Failed> {
    match outcome {
        Outcome::Refused(SplitRefusal::TooLarge) => Err(Failed::NotDone(Reason::TooLarge)),
        Outcome::Refused(why) => Err(Failed::NotDone(Reason::Refused(why))),
        outcome => Ok(outcome),
    }
}

fn result_of(outcome: &Outcome) -> Option<ClientResult> {
    match outcome {
        Outcome::Done => Some(ClientResult::Done),
        Outcome::Value(value) => Some(ClientResult::Value(value.clone())),
        Outcome::Swapped(swapped) => Some(ClientResult::Swapped(*swapped)),
        Outcome::Refused(_) => None,
    }
}
