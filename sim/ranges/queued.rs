//! A range's install that meets the deletes of that range that still wait on its node
//! (SHARD.md §5; D-220).
//!
//! A node applies the entries of all its ranges one at a time, in the order in which it learned
//! that they are committed. So a range's entries can wait behind many of another's. Here a node
//! falls behind on two ranges, which the two other nodes lead. It is fed the log of the second
//! range first. Then it is fed the end of the first range's, which deletes [`KEYS`] keys, and is
//! cut off from that range's leader again. The deletes are committed there, and wait. The other
//! two nodes put every key back. They write on, until the leader gives the node up and compacts
//! its log past the deletes. Then the cut heals. The leader's snapshot has every key, and its
//! install meets the deletes in the node's queue.
//!
//! [`queued`] builds that on every seed. At its end the node leads the range, a client reads
//! every key there, and the node's disk is read. No message is lost at random, as in
//! `super::placeholder` and for its reason. Duplicates, delays, reordering and the disk's latency
//! stay.
// D-220

use std::collections::BTreeSet;
use std::io;
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{ClientOp, ClientResult, Environment, Network, Socket, TraceEvent};
use ananke_raft::apply::user_key;
use ananke_raft::client::{Reply, Request};
use ananke_shard::client::{RangedRequest, RangedResponse};
use ananke_shard::descriptor::FIRST_GENERATION;
use ananke_shard::range::RangeId;
use ananke_shard::variant::NodeVariants;
use bytes::Bytes;

use super::placeholder::{Run, on, sound};
use super::{FIRST_RANGE, NODES};
use crate::lin::{self, History};
use crate::raft::{self, client_addr, server_addr, to_command, to_result};
use crate::reseed::keys_on_disk;
use crate::switch::SwitchWaits;

/// The range that is installed, `[k0, k2)`.
pub const INSTALLED: u64 = FIRST_RANGE;
/// The range whose entries the deletes wait behind, `[k2, k4)`.
pub const AHEAD: u64 = FIRST_RANGE + 1;
/// How many keys the waiting entries delete and the snapshot has again.
pub const KEYS: u64 = 48;

/// The nodes' snapshot threshold. A leader takes a snapshot once its log is longer, and gives a
/// silent follower up once it is behind by more.
const THRESHOLD: u64 = 256;
/// How many entries of [`AHEAD`] the deletes wait behind. No more than [`THRESHOLD`], so that the
/// node is fed them from the log.
const BACKLOG: u64 = 240;
/// How many writes the installed range has before its keys are deleted. With the keys written
/// twice and deleted once its log stays under [`THRESHOLD`], and passes it soon after. So the
/// snapshot has every key, and is taken early.
const BEFORE: u64 = 90;
/// How many writes follow the keys' second put. The node is then behind by more than
/// [`THRESHOLD`].
const AFTER: u64 = THRESHOLD + 10 - KEYS;
/// How many entries of [`AHEAD`] the node has still to apply when the cut heals. A snapshot is
/// there and on the node's disk in about as long as they take.
const LEFT: u64 = 40;
/// How many reads a client has unanswered at a time: under the replica's bound on them.
const READS_AT_ONCE: usize = 8;
/// How long the node has after the install, for what was in its queue.
const SETTLE: Duration = Duration::from_millis(300);

/// One run of [`queued`].
#[derive(Clone, Debug)]
pub struct Queued {
    /// The seed.
    pub seed: u64,
    /// The run's trace.
    pub records: Vec<TraceRecord>,
    /// The node that fell behind.
    pub node: u64,
    /// Where the cut healed for the last time.
    pub healed: usize,
    /// Where the node read its install back.
    pub installed: usize,
    /// The client that read the keys at the node, if the node's replica still applied entries.
    pub reader: Option<u64>,
    /// Those of the keys that are on the node's disk at the end.
    pub kept: BTreeSet<Bytes>,
}

/// What an install and the deletes that waited left of the keys.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Found {
    /// The entries of the range that the node applied from the engine's numbering of the switch
    /// to the install's end. Each is a delete.
    pub inside: usize,
    /// The keys that the node's disk does not hold.
    pub lost: usize,
    /// The keys that a client of the node found missing.
    pub unread: usize,
    /// Whether the node's store refused an entry of the range, so that its replica applies
    /// nothing more.
    pub refused: bool,
    /// How often the node's jobs and installs waited for each other from the heal on.
    pub waits: SwitchWaits,
}

/// Key `n` of [`KEYS`].
fn key(n: u64) -> Bytes {
    Bytes::from(format!("k1{n:02}"))
}

/// A client's operations, in the order it sends them.
fn keys(op: impl Fn(Bytes) -> ClientOp) -> Vec<ClientOp> {
    (0..KEYS).map(|n| op(key(n))).collect()
}

/// `count` writes at the first key of `range`, which no one reads.
fn writes(range: u64, count: u64) -> Vec<ClientOp> {
    let key = Bytes::from(format!("k{}", (range - FIRST_RANGE) * 2));
    (0..count)
        .map(|n| ClientOp::Put {
            key: key.clone(),
            value: Bytes::from(n.to_string()),
        })
        .collect()
}

fn put(value: &'static str) -> impl Fn(Bytes) -> ClientOp {
    move |key| ClientOp::Put {
        key,
        value: Bytes::from(value),
    }
}

/// A client's operations on their way.
struct Asked {
    /// The client.
    client: u64,
    /// The range and the server it asks.
    of: (u64, u64),
    /// How many operations it has.
    count: usize,
    /// Where the trace stood when it began.
    from: usize,
}

/// Has a client ask `ops` of `range` at `server`, at most `at_once` of them unanswered at a time.
fn ask(
    run: &mut Run,
    client: u64,
    (range, server): (u64, u64),
    ops: Vec<ClientOp>,
    at_once: usize,
) -> Asked {
    let asked = Asked {
        client,
        of: (range, server),
        count: ops.len(),
        from: run.sim().trace_len(),
    };
    let env = run.cluster.operator();
    env.clone().spawn("client", async move {
        // What it is not answered is missing from the trace, where the run waits for it.
        let _ = operate(env, client, (range, server), ops, at_once).await;
    });
    asked
}

/// The client itself. Every operation is in the history from its send to its answer.
async fn operate<E: Environment>(
    env: E,
    client: u64,
    (range, server): (u64, u64),
    ops: Vec<ClientOp>,
    at_once: usize,
) -> io::Result<()> {
    let socket = env.net().bind(client_addr(client)).await?;
    let mut unsent = (1_u64..).zip(ops);
    let mut waiting = BTreeSet::new();
    loop {
        while waiting.len() < at_once
            && let Some((seq, op)) = unsent.next()
        {
            let request = RangedRequest {
                range: RangeId(range),
                generation: FIRST_GENERATION,
                request: Request {
                    client,
                    seq,
                    command: to_command(&op),
                },
            };
            env.trace(TraceEvent::ClientInvoke { client, seq, op });
            socket.send(server_addr(server), request.encode()).await?;
            waiting.insert(seq);
        }
        if waiting.is_empty() {
            return Ok(());
        }
        let (_, bytes) = socket.recv().await?;
        let answer = RangedResponse::decode(bytes)?.response;
        if let Reply::Outcome(outcome) = answer.reply
            && waiting.remove(&answer.seq)
        {
            env.trace(TraceEvent::ClientReturn {
                client,
                seq: answer.seq,
                result: to_result(outcome),
            });
        }
    }
}

/// Runs on until the client has every answer, and returns the last entry of the range that the
/// server had applied by then. It answers an operation once it has applied it, so no operation of
/// the client is past that entry.
fn answered(run: &mut Run, asked: &Asked) -> Result<u64, String> {
    let (range, server) = asked.of;
    let what = format!(
        "client {} was not answered by server {server}",
        asked.client
    );
    let (mut left, mut last) = (asked.count, 0);
    run.until(asked.from, &what, |record| {
        match record.event {
            TraceEvent::RaftApply {
                server: at,
                range: of,
                index,
                ..
            } if (of, at) == asked.of => last = index,
            TraceEvent::ClientReturn { client, .. } if client == asked.client => left -= 1,
            _ => {}
        }
        left == 0
    })?;
    if last == 0 {
        return run.not_built(format!("server {server} applied nothing of range {range}"));
    }
    Ok(last)
}

/// Runs on until `node` knows that the entry at `index` of `range` is committed. From then it is
/// in the queue of the node's `apply` task.
fn committed(
    run: &mut Run,
    from: usize,
    node: u64,
    range: u64,
    index: u64,
) -> Result<usize, String> {
    let what = format!("node {node} did not commit {index} of range {range}");
    run.until(from, &what, |record| {
        matches!(record.event, TraceEvent::RaftCommit { server, range: of, index: at, .. }
            if (server, of) == (node, range) && at >= index)
    })
}

/// The install beside the waiting deletes, for `seed`, every node under `variants`.
///
/// The cut heals once the leader has compacted its log past the deletes and the node has
/// [`LEFT`] entries of the other range to apply before them. Where the leader is late, the node
/// is past some of the deletes, or all, when the snapshot comes. [`Queued::check`] counts what
/// met.
///
/// # Errors
///
/// What of this did not come about, with the seed.
pub fn queued(seed: u64, variants: NodeVariants) -> Result<Queued, String> {
    let mut run = Run::of(seed, NODES, |config| {
        config.raft.snapshot_threshold = THRESHOLD;
        config.node = variants;
    })?;
    let leader = raft::leader_of_range(&run.cluster.sim, INSTALLED);
    let other = leader % NODES + 1;
    let node = (1..=NODES).sum::<u64>() - leader - other;
    run.lead(AHEAD, other, [1, 2, 3])?;
    let (behind, leads, feeds) = (run.node(node), run.node(leader), run.node(other));
    let everything = usize::MAX;

    let mut first = writes(INSTALLED, BEFORE);
    first.extend(keys(put("first")));
    let first = ask(&mut run, 1, (INSTALLED, leader), first, everything);
    let last = answered(&mut run, &first)?;
    committed(&mut run, first.from, node, INSTALLED, last)?;

    run.sim().partition(&[behind], &[leads, feeds]);
    let deletes = keys(|key| ClientOp::Delete { key });
    let deletes = ask(&mut run, 2, (INSTALLED, leader), deletes, everything);
    let backlog = writes(AHEAD, BACKLOG);
    let backlog = ask(&mut run, 3, (AHEAD, other), backlog, everything);
    let deleted = answered(&mut run, &deletes)?;
    let backlog = answered(&mut run, &backlog)?;

    // The other range's log first, and the deletes behind it.
    let fed = run.sim().trace_len();
    run.sim().heal();
    run.sim().partition(&[behind], &[leads]);
    committed(&mut run, fed, node, AHEAD, backlog)?;
    run.sim().heal();
    committed(&mut run, fed, node, INSTALLED, deleted)?;
    run.sim().partition(&[behind], &[leads]);

    let again = keys(put("again"));
    let again = ask(&mut run, 4, (INSTALLED, leader), again, everything);
    let last = answered(&mut run, &again)?;
    let more = writes(INSTALLED, AFTER);
    let more = ask(&mut run, 5, (INSTALLED, leader), more, everything);
    let what = "the leader did not compact its log past the deletes";
    run.until(again.from, what, |record| {
        matches!(record.event, TraceEvent::RaftCompacted { server, range: INSTALLED, through }
            if server == leader && through >= last)
    })?;
    run.until(
        fed,
        "the node applied nothing ahead of the deletes",
        |record| {
            matches!(record.event, TraceEvent::RaftApply { server, range: AHEAD, index, .. }
            if server == node && index + LEFT >= backlog)
        },
    )?;
    let healed = run.sim().trace_len();
    run.sim().heal();
    let installed = run.until(healed, "the node was not fed the snapshot", |record| {
        matches!(record.event, TraceEvent::RaftSnapshot {
            server, range: INSTALLED, last_index, taken: false, ..
        } if server == node && last_index >= last)
    })?;
    answered(&mut run, &more)?;
    run.sim().run_for(SETTLE);

    let mut reader = None;
    if !refused(&run.sim().trace_from(healed), node) {
        run.lead(INSTALLED, node, [1, 2, 3])?;
        let gets = keys(|key| ClientOp::Get { key });
        let gets = ask(&mut run, 6, (INSTALLED, node), gets, READS_AT_ONCE);
        answered(&mut run, &gets)?;
        reader = Some(gets.client);
    }
    let records = run.sim().trace();
    let at = usize::try_from(node - 1).expect("small");
    let store = run.cluster.nodes[at].1.engine.dir.clone();
    run.crash(node);
    run.sim().restart(behind);
    let span = (user_key(&key(0)), user_key(&key(KEYS)));
    let Some(kept) = keys_on_disk(run.sim(), behind, &store, span.0, span.1) else {
        return run.not_built("the node's disk was not read");
    };
    Ok(Queued {
        seed,
        records,
        node,
        healed,
        installed,
        reader,
        kept,
    })
}

/// Whether `node`'s store refused an entry in `records`.
fn refused(records: &[TraceRecord], node: u64) -> bool {
    records.iter().any(|record| {
        on(record, node) && matches!(record.event, TraceEvent::RaftServerFailed { .. })
    })
}

impl Queued {
    /// The correct node's verdict. The run is sound. The node holds the range for its install, so
    /// it applied no entry of the range inside the switch. Every key that the snapshot has is on
    /// its disk, a client reads each of them there, and the history is linearizable.
    ///
    /// # Errors
    ///
    /// Every clause that does not hold, with the seed.
    pub fn check(&self) -> Result<Found, String> {
        let found = self.found()?;
        let mut wrong = Vec::new();
        if let Err(why) = sound(self.seed, &self.records) {
            wrong.push(why);
        }
        let Found {
            inside,
            lost,
            unread,
            refused,
            ..
        } = found;
        if (inside, lost, unread, refused) != (0, 0, 0, false) {
            wrong.push(format!("{found:?}"));
        }
        if let Err(violation) = lin::check(&History::from_trace(&self.records)) {
            wrong.push(violation.to_string());
        }
        self.verdict(wrong, found)
    }

    /// The verdict on the node whose entries do not wait, `JobsRunInsideTheSwitch`. The keys it
    /// lost are those of deletes that it applied inside the switch. A client that reads there
    /// finds each of them missing, and the history is not linearizable where it finds one. No
    /// fold over the log sees any of it. The run is sound but where the node's store refused an
    /// entry, which the install had covered when it was applied.
    ///
    /// # Errors
    ///
    /// Every clause that does not hold, with the seed.
    pub fn caught(&self) -> Result<Found, String> {
        let found = self.found()?;
        let mut wrong = Vec::new();
        if sound(self.seed, &self.records).is_err() != found.refused {
            wrong.push(format!("{:?}", sound(self.seed, &self.records)));
        }
        if found.lost > found.inside {
            wrong.push(String::from("a key went that no late delete took"));
        }
        if self.reader.is_some() {
            if found.unread != found.lost {
                wrong.push(String::from("the client and the disk disagree"));
            }
            let history = lin::check(&History::from_trace(&self.records));
            if history.is_err() != (found.unread > 0) {
                wrong.push(format!("the history: {history:?}"));
            }
        }
        if !wrong.is_empty() {
            wrong.push(format!("{found:?}"));
        }
        self.verdict(wrong, found)
    }

    fn verdict(&self, wrong: Vec<String>, found: Found) -> Result<Found, String> {
        if wrong.is_empty() {
            return Ok(found);
        }
        Err(format!("seed {}: {}", self.seed, wrong.join("; ")))
    }

    /// What the run left, read off the trace and the disk.
    fn found(&self) -> Result<Found, String> {
        let after = &self.records[self.healed..];
        let to_the_end = &self.records[self.healed..self.installed];
        // The engine numbers a switch when it is asked for it, and spawns the task that makes it.
        let numbered = to_the_end.iter().rposition(|record| {
            on(record, self.node)
                && matches!(
                    record.event,
                    TraceEvent::TaskSpawned {
                        name: "span-install",
                        ..
                    }
                )
        });
        let Some(numbered) = numbered else {
            return Err(format!("seed {}: the install has no switch", self.seed));
        };
        let inside = to_the_end[numbered..]
            .iter()
            .filter(|record| {
                matches!(record.event, TraceEvent::RaftApply { server, range: INSTALLED, .. }
                    if server == self.node)
            })
            .count();
        let unread = after
            .iter()
            .filter(|record| {
                matches!(&record.event, TraceEvent::ClientReturn {
                    client, result: ClientResult::Value(None), ..
                } if Some(*client) == self.reader)
            })
            .count();
        let on_the_node: Vec<TraceRecord> = after
            .iter()
            .filter(|record| on(record, self.node))
            .cloned()
            .collect();
        Ok(Found {
            inside,
            lost: (0..KEYS).filter(|n| !self.kept.contains(&key(*n))).count(),
            unread,
            refused: refused(after, self.node),
            waits: SwitchWaits::of(&on_the_node),
        })
    }
}

impl Queued {
    /// Never committed.
    pub fn timeline(&self) -> String {
        let ms = |r: &TraceRecord| r.at.as_nanos() as f64 / 1e6;
        let first = |what: &dyn Fn(&TraceRecord) -> bool| self.records.iter().find(|r| what(r)).map(ms);
        let last = |what: &dyn Fn(&TraceRecord) -> bool| self.records.iter().rev().find(|r| what(r)).map(ms);
        let node = self.node;
        let partitions: Vec<f64> = self.records.iter().filter(|r| matches!(r.event, TraceEvent::LinkBlocked { .. } | TraceEvent::LinkUnblocked { .. } | TraceEvent::PartitionStarted { .. } | TraceEvent::PartitionHealed { .. })).map(ms).collect();
        let mut partitions = partitions; partitions.dedup();
        let applied = |server: u64, range: u64| -> String {
            let all: Vec<(u64, f64)> = self.records.iter().filter_map(|r| match r.event {
                TraceEvent::RaftApply { server: s, range: g, index, .. } if (s, g) == (server, range) => Some((index, ms(r))),
                _ => None,
            }).collect();
            all.iter().enumerate().filter(|(i, (_, _))| i % 40 == 0 || *i + 1 == all.len()).map(|(_, (i, t))| format!("{i}@{t:.0}")).collect::<Vec<_>>().join(" ")
        };
        let committed = |server: u64, range: u64| -> String {
            self.records.iter().filter_map(|r| match r.event {
                TraceEvent::RaftCommit { server: s, range: g, index, .. } if (s, g) == (server, range) => Some(format!("{index}@{:.0}", ms(r))),
                _ => None,
            }).collect::<Vec<_>>().join(" ")
        };
        let others: Vec<String> = self.records.iter().filter_map(|r| match &r.event {
            TraceEvent::RaftSnapshot { server, range: INSTALLED, last_index, taken, .. } => Some(format!("snapshot(server {server}, {last_index}, taken {taken}) decided {:.0} @{:.0}", r.decided.as_nanos() as f64 / 1e6, ms(r))),
            TraceEvent::RaftCompacted { server, range: INSTALLED, through } => Some(format!("compacted(server {server}, {through})@{:.0}", ms(r))),
            TraceEvent::TaskSpawned { name: "span-install", .. } if on(r, node) => Some(format!("numbered@{:.0}", ms(r))),
            TraceEvent::SpanInstalled { .. } if on(r, node) => Some(format!("switched@{:.0}", ms(r))),
            _ => None,
        }).collect();
        let clients: Vec<String> = (1..=6).map(|c| format!("client {c}: {:?}..{:?}",
            first(&|r| matches!(r.event, TraceEvent::ClientInvoke { client, .. } if client == c)),
            last(&|r| matches!(r.event, TraceEvent::ClientReturn { client, .. } if client == c)))).collect();
        format!("seed {} node {node}\n  links {partitions:.0?}\n  healed {:.0}\n  clients {clients:?}\n  the node's applies of the installed {}\n  of the other {}\n  the node's commits of the installed {}\n  of the other {}\n  {}",
            self.seed, ms(&self.records[self.healed]), applied(node, INSTALLED), applied(node, AHEAD), committed(node, INSTALLED), committed(node, AHEAD), others.join("\n  "))
    }
}
