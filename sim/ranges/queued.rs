//! A range's install that meets the deletes of that range that still wait on its node
//! (SHARD.md §5; D-220).
//!
//! A node applies the entries of all its ranges one at a time, in the order in which it learned
//! that they are committed. So a range's entries can wait behind many of another's. Here a node
//! is cut off from the two others, which lead a range each. A client of the first range deletes
//! [`KEYS`] keys and puts every one of them again. The other range takes [`BACKLOG`] writes. Then
//! the node is fed the whole log of the other range, and of the first range one message, which
//! has the deletes and no more. It is cut off from the first range's leader again. It knows that
//! the deletes are committed, and they wait behind the other range's entries. The leader gives
//! the node up, and compacts its log past the deletes and the puts. The cut heals. The leader's
//! snapshot has every key, and its install meets the deletes in the node's queue.
//!
//! [`queued`] builds that on every seed. The seed also says how far the queue is when the cut
//! heals, so that the install comes before the first delete on some seeds and among the deletes
//! on others. At the end the node leads the range, a client reads every key there, and the node's
//! disk is read. No message is lost at random, as in `super::placeholder` and for its reason.
//! Duplicates, delays, reordering and the disk's latency stay.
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
/// How many keys the waiting entries delete and the snapshot has again. It is also how many
/// entries a leader puts in one message. A leader that a follower has just refused sends it one
/// message and waits for the answer. So the first one that the node takes has every delete, and
/// no put.
pub const KEYS: u64 = 48;

/// The nodes' snapshot threshold. A leader takes a snapshot once its log is longer, and gives a
/// silent follower up once it is behind by more.
const THRESHOLD: u64 = 160;
/// How many entries of [`AHEAD`] the deletes wait behind. No more than [`THRESHOLD`], so that the
/// node is fed them from the log.
const BACKLOG: u64 = 150;
/// How many entries of [`INSTALLED`] the node lacks when it is fed the deletes: no more than
/// [`THRESHOLD`] either.
const BEHIND: u64 = 150;
/// The writes among them that follow the deletes and the puts. The leader's log is longer than
/// [`THRESHOLD`] with them and is not before, so its snapshot has every key.
const FILLED: u64 = BEHIND - 2 * KEYS;
/// How many writes follow when the node has the deletes. The node is then behind by more than
/// [`THRESHOLD`], whether or not its leader heard that it took them.
const AFTER: u64 = THRESHOLD + 10 - (BEHIND - KEYS);
/// The most entries of [`AHEAD`] that the node has still to apply when the cut heals. The
/// snapshot is on the node's disk, and its switch has its number, in about as long as 30 take.
const LEFT: u64 = 40;
/// The slice the run advances by while it waits to cut the node off behind the deletes: no more
/// than a message needs, so that the answer to them does not get through.
const FINE: Duration = Duration::from_millis(1);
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
/// The cut heals once the leader has compacted its log past the puts and the node has no more
/// than `seed %` [`LEFT`] entries of the other range to apply before the deletes. [`Found`] says
/// what met.
///
/// # Errors
///
/// What of this did not come about, with the seed.
pub fn queued(seed: u64, variants: NodeVariants) -> Result<Queued, String> {
    let mut run = Run::of(seed, NODES, |config| {
        config.raft.snapshot_threshold = THRESHOLD;
        config.raft.max_batch = usize::try_from(KEYS).expect("small");
        config.node = variants;
    })?;
    let leader = raft::leader_of_range(&run.cluster.sim, INSTALLED);
    let other = leader % NODES + 1;
    let node = (1..=NODES).sum::<u64>() - leader - other;
    run.lead(AHEAD, other, [1, 2, 3])?;
    let (behind, leads, feeds) = (run.node(node), run.node(leader), run.node(other));
    let everything = usize::MAX;

    let first = ask(
        &mut run,
        1,
        (INSTALLED, leader),
        keys(put("first")),
        everything,
    );
    let last = answered(&mut run, &first)?;
    committed(&mut run, first.from, node, INSTALLED, last)?;

    run.sim().partition(&[behind], &[leads, feeds]);
    let backlog = writes(AHEAD, BACKLOG);
    let backlog = ask(&mut run, 2, (AHEAD, other), backlog, everything);
    let deletes = keys(|key| ClientOp::Delete { key });
    let deletes = ask(&mut run, 3, (INSTALLED, leader), deletes, everything);
    let deleted = answered(&mut run, &deletes)?;
    let again = ask(
        &mut run,
        4,
        (INSTALLED, leader),
        keys(put("again")),
        everything,
    );
    let last = answered(&mut run, &again)?;
    let more = writes(INSTALLED, FILLED);
    let more = ask(&mut run, 5, (INSTALLED, leader), more, everything);
    answered(&mut run, &more)?;
    let backlog = answered(&mut run, &backlog)?;

    // The other range's log first, and the deletes behind it.
    let fed = run.sim().trace_len();
    run.sim().heal();
    run.sim().partition(&[behind], &[leads]);
    committed(&mut run, fed, node, AHEAD, backlog)?;
    let fed_the_deletes = run.sim().trace_len();
    run.sim().heal();
    let what = "the node did not take the deletes";
    run.until_by(FINE, fed_the_deletes, what, |record| {
        matches!(record.event, TraceEvent::RaftCommit { server, range: INSTALLED, index, .. }
            if server == node && index >= deleted)
    })?;
    run.sim().partition(&[behind], &[leads]);

    let more = writes(INSTALLED, AFTER);
    let more = ask(&mut run, 6, (INSTALLED, leader), more, everything);
    let what = "the leader did not compact its log past the puts";
    run.until(more.from, what, |record| {
        matches!(record.event, TraceEvent::RaftCompacted { server, range: INSTALLED, through }
            if server == leader && through >= last)
    })?;
    let what = "the node did not apply what is ahead of the deletes";
    run.until(fed, what, |record| {
        matches!(record.event, TraceEvent::RaftApply { server, range: AHEAD, index, .. }
            if server == node && index + seed % LEFT >= backlog)
    })?;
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
        let gets = ask(&mut run, 7, (INSTALLED, node), gets, READS_AT_ONCE);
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
    /// Never committed: when what happened, in ms from the heal.
    pub fn timeline(&self) -> String {
        let ms = |at: ananke_env::Instant| at.as_nanos() as f64 / 1e6;
        let zero = ms(self.records[self.healed].at);
        let node = self.node;
        let deletes: Vec<f64> = self.records.iter().filter_map(|r| match r.event {
            TraceEvent::RaftApply { server, range: INSTALLED, index, .. } if server == node && index > KEYS + 1 => Some(ms(r.at) - zero),
            _ => None,
        }).take(KEYS as usize).collect();
        let ahead = self.records.iter().filter(|r| matches!(r.event, TraceEvent::RaftApply { server, range: AHEAD, .. } if server == node)).map(|r| ms(r.at) - zero).next_back();
        let fed = self.records.iter().filter(|r| matches!(r.event, TraceEvent::RaftCommit { server, range: AHEAD, index, .. } if server == node && index >= BACKLOG)).map(|r| ms(r.at) - zero).next();
        let fed_the_deletes = self.records.iter().filter(|r| matches!(r.event, TraceEvent::RaftCommit { server, range: INSTALLED, index, .. } if server == node && index > KEYS + 1)).map(|r| (r.event.clone(), ms(r.at) - zero)).next();
        let others: Vec<String> = self.records.iter().filter_map(|r| match &r.event {
            TraceEvent::RaftSnapshot { server, range: INSTALLED, last_index, taken, .. } => Some(format!("snapshot(server {server}, {last_index}, taken {taken}) {:.0}..{:.0}", ms(r.decided) - zero, ms(r.at) - zero)),
            TraceEvent::RaftCompacted { server, range: INSTALLED, through } => Some(format!("compacted(server {server}, {through}) {:.0}", ms(r.at) - zero)),
            TraceEvent::RaftSwitchWaited { range: INSTALLED, install, .. } if on(r, node) => Some(format!("waited(install {install}) {:.0}..{:.0}", ms(r.decided) - zero, ms(r.at) - zero)),
            TraceEvent::TaskSpawned { name: "span-install", .. } if on(r, node) => Some(format!("numbered {:.0}", ms(r.at) - zero)),
            TraceEvent::SpanInstalled { .. } if on(r, node) => Some(format!("switched {:.0}", ms(r.at) - zero)),
            _ => None,
        }).collect();
        format!("SEED {} node {node}, healed at {zero:.0}, ends at {:.0}: the backlog known {fed:.0?}, the deletes known {fed_the_deletes:.0?}, the backlog applied {ahead:.0?}, the deletes applied {:.0?}..{:.0?} ({}); {}; {:?}",
            self.seed, ms(self.records.last().expect("some").at), deletes.first(), deletes.last(), deletes.len(), others.join(", "), self.found())
    }
}
