//! A server goes away for long and comes back, and its ranges are copied for it then and not
//! before (RAFT.md §1).
//!
//! Three servers of six replicas, as in [`mod@crate::reseed`], and a writer of large values for
//! each user range. They run with [`copies_on_demand`](ananke_raft::core::RaftConfig::copies_on_demand):
//! each cuts its logs by records.
//! Server [`AWAY`] goes away, and the writes go on until every log is cut past what it holds. Then
//! it comes back. In half of the runs the two others start again at that moment, so whoever leads
//! has a record on its disk and no copy. They crash in the step in which one of them cuts a log: the
//! record that stands in for what it cuts has to be on its disk by then.
//!
//! [`Copies`] says who copied a range before that moment and after it, how long the server that
//! came back needed until it had everything that was committed at its start, and how many entries a
//! log held at most.
// D-301: a copy is taken when one has to be sent.

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::sim::{Sim, TraceRecord};
use ananke_env::{Environment, Instant, NodeId, TraceEvent};
use ananke_raft::core::{ENTRY_COST, STREAM_ROOM, Variant, Variants};
use ananke_shard::server::ServerConfig;
use ananke_shard::variant::NodeVariants;

use crate::ranges::{FIRST_RANGE, RANGES};
use crate::reseed::{DOWN, SERVERS, config, padded_writer, server_config};

/// The server that goes away and comes back.
pub const AWAY: u64 = 3;
/// The length of a value.
pub const VALUE: usize = 4 << 10;
/// How many bytes a log may hold. The entries of these values reach it long before their number
/// reaches [`crate::reseed::SNAPSHOT_THRESHOLD`].
pub const LOG_BYTES: u64 = 64 << 10;
/// How many of these values are the bound on the bytes.
pub const BOUND: u64 = LOG_BYTES / (VALUE as u64 + ENTRY_COST);
/// How much the engine of a server collects before it writes a table, and how long a segment of its
/// log is. In [`mod@crate::reseed`] that is 16 KiB, which four of these values fill. The flusher would
/// have work without a pause then, and a take waits for a pause.
pub const MEMTABLE: u64 = 256 << 10;
/// How many of them are four times that bound, which is what a leader holds for a server that is away.
pub const BOUND_FOR_ONE_AWAY: u64 = STREAM_ROOM * LOG_BYTES / (VALUE as u64 + ENTRY_COST);
/// How long it takes at most until a server asks for the record behind which it cuts a log that is
/// due. It looks at its logs in a tick, which is 10 ms. A leader has to know by then what its
/// followers have, and an answer of theirs that is lost is made good by the one to the next
/// heartbeat: that comes within two ticks, and a message needs up to 8 ms for each way.
pub const SOON: Duration = Duration::from_millis(50);
/// The longest that the server which came back may need for all its ranges. In 100 runs it needed 4.6
/// seconds, most of them for a disk that has much else to do.
pub const BACK: Duration = Duration::from_secs(6);

/// How long the three servers run before anything happens.
const BEFORE: Duration = Duration::from_secs(3);
/// How long the server is away.
const GONE: Duration = Duration::from_secs(6);
/// The longest that the run waits for it, and the slice in which it waits.
const AFTER: Duration = Duration::from_secs(10);
const SLICE: Duration = Duration::from_millis(50);
/// The longest that a run waits for the next cut of a log. While a server is away the logs of each range
/// that another one leads grow, and each is cut several times in a second.
const CUTS: Duration = Duration::from_secs(1);

/// How the servers of a run are set up.
#[derive(Clone, Copy, Debug)]
pub struct Setup {
    /// Whether a leader copies its range only when a follower needs the copy.
    pub on_demand: bool,
    /// The bound on the bytes of a log.
    pub log_bytes: u64,
    /// The core's mistakes.
    pub variants: Variants,
}

impl Setup {
    /// As the program runs.
    #[must_use]
    pub fn correct() -> Self {
        Self {
            on_demand: true,
            log_bytes: LOG_BYTES,
            variants: Variants::correct(),
        }
    }

    /// The same with one mistake of the core.
    #[must_use]
    pub fn with(variant: Variant) -> Self {
        Self {
            variants: variant.into(),
            ..Self::correct()
        }
    }

    fn server(self, id: u64) -> ServerConfig {
        let mut server = server_config(id, self.variants, NodeVariants::correct());
        server.raft.copies_on_demand = self.on_demand;
        server.raft.log_bytes = self.log_bytes;
        server.raft.snapshot_chunk = VALUE;
        server.engine.memtable_bytes = MEMTABLE;
        server.engine.segment_bytes = MEMTABLE;
        server
    }
}

/// One run.
#[derive(Clone, Debug)]
pub struct Copies {
    /// The seed.
    pub seed: u64,
    /// Whether the two others started again as the server came back.
    pub restarted: bool,
    /// The core's mistakes.
    pub variants: Variants,
    /// The copies of user ranges that were taken before the server came back, and after it: whose,
    /// and of which range.
    pub early: Vec<(u64, u64)>,
    /// See [`Copies::early`].
    pub late: Vec<(u64, u64)>,
    /// The user ranges of which the server installed a copy after it came back, once for each copy.
    pub installed: Vec<u64>,
    /// For each user range: how long after its start the server that was away had all that was
    /// committed at that moment. `None` if it never had.
    pub back: BTreeMap<u64, Option<Duration>>,
    /// The copies whose range no server lacked when they were taken: whose, and of which range. A
    /// server lacks a range that it can get by a copy alone, for the taker's log starts behind its end.
    pub for_nobody: Vec<(u64, u64)>,
    /// The logs that were due and were not cut in time before the server came back: whose, and of
    /// which range. `Logs::not_cut` says what in time means.
    pub overdue: Vec<(u64, u64)>,
    /// Whether the two others crashed in the step in which one of them cut a log.
    pub at_a_cut: bool,
    /// Whether a log was cut while the third was away. A client goes on asking the leader that it knows,
    /// so where the third led every range nobody writes until it is back.
    pub written: bool,
    /// The logs that had been cut further than the record reached that their server had on its disk
    /// when it started again: whose, and of which range.
    pub unrecorded: Vec<(u64, u64)>,
    /// The most entries that a log of a user range held while every server was there, while one was
    /// away, and in the whole run. While a server makes a copy it cuts nothing.
    pub most: (u64, u64, u64),
    /// The run.
    pub records: Vec<TraceRecord>,
}

impl Copies {
    /// The figures of the run, in one line.
    #[must_use]
    pub fn figures(&self) -> String {
        format!(
            "seed {}, the others start again: {}; {} copies while nobody could take one, then {} \
             and {} installs; back after {:?}; a log held {} entries, {} with one away and {} \
             at any time",
            self.seed,
            self.restarted,
            self.early.len(),
            self.late.len(),
            self.installed.len(),
            self.back.values().max(),
            self.most.0,
            self.most.1,
            self.most.2
        )
    }

    /// What has to hold on every run.
    ///
    /// # Errors
    ///
    /// The first violation, with the seed.
    pub fn check(&self) -> Result<(), String> {
        let fail = |what: String| Err(format!("{what}: {}", self.figures()));
        crate::raft_checks(&self.records, SERVERS, self.variants).or_else(fail)?;
        ananke_shard::invariants::all(&self.records).or_else(fail)?;
        if let Some((server, range)) = self.early.first() {
            return fail(format!("server {server} copied range {range} for nobody"));
        }
        if let Some((server, range)) = self.overdue.first() {
            return fail(format!(
                "server {server} did not cut its log of range {range} in time"
            ));
        }
        if let Some((server, range)) = self.unrecorded.first() {
            return fail(format!(
                "server {server} cut its log of range {range} before the record was on its disk"
            ));
        }
        if self.restarted && self.written && !self.at_a_cut {
            return fail(format!("no server cut a log within {CUTS:?}"));
        }
        let slow = |back: &Option<Duration>| back.is_none_or(|took| took > BACK);
        if let Some((range, _)) = self.back.iter().find(|(_, back)| slow(back)) {
            return fail(format!(
                "server {AWAY} has not all of range {range} {BACK:?} after its start"
            ));
        }
        if let Some((server, range)) = self.for_nobody.first() {
            return fail(format!(
                "server {server} copied range {range}, which nobody lacked"
            ));
        }
        Ok(())
    }
}

/// Runs `seed`. With `restarted` the two servers that stayed start again as the third comes back.
///
/// # Panics
///
/// Panics if the clients' counter is poisoned.
#[must_use]
pub fn run(seed: u64, setup: Setup, restarted: bool) -> Copies {
    let mut sim = Sim::with_panic_decoder(config(seed), &ananke_shard::frame::studio);
    let nodes: Vec<NodeId> = (0..SERVERS).map(|_| sim.add_node()).collect();
    let client = sim.add_node();
    let at = |id: u64| nodes[usize::try_from(id - 1).expect("small")];
    let spawn = |sim: &Sim, id: u64| {
        let env = sim.env(at(id));
        let inner = env.clone();
        env.spawn("node", async move {
            let _ = ananke_shard::server::run(inner, setup.server(id)).await;
        });
    };
    let committed: Arc<Mutex<u64>> = Arc::default();
    for id in 1..=SERVERS {
        spawn(&sim, id);
    }
    for i in 0..RANGES {
        let env = sim.env(client);
        let inner = env.clone();
        let committed = committed.clone();
        let range = FIRST_RANGE + i;
        env.spawn(
            "client",
            padded_writer(inner, i + 1, range, committed, VALUE),
        );
    }

    sim.run_for(BEFORE);
    let gone = sim.trace_len();
    sim.crash(at(AWAY));
    sim.run_for(GONE);
    let written = sim.trace_from(gone).iter().any(cuts);
    let at_a_cut = restarted && runs_to_a_cut(&mut sim);
    if restarted {
        sim.crash(at(1));
        sim.crash(at(2));
        sim.run_for(DOWN);
        sim.restart(at(1));
        spawn(&sim, 1);
        sim.restart(at(2));
        spawn(&sim, 2);
    }
    let start = sim.trace_len();
    let before = Logs::of(&sim.trace());
    let since = sim.now();
    sim.restart(at(AWAY));
    spawn(&sim, AWAY);
    let mut back = BTreeMap::new();
    let mut waited = Duration::ZERO;
    while waited < AFTER && (back.is_empty() || back.values().any(Option::is_none)) {
        sim.run_for(SLICE);
        waited += SLICE;
        let came = sim.trace_from(start);
        back = before
            .committed
            .iter()
            .map(|(&range, &committed)| {
                let has = came.iter().find(|record| match record.event {
                    TraceEvent::RaftApply {
                        server: AWAY,
                        range: of,
                        index,
                        ..
                    }
                    | TraceEvent::RaftSnapshot {
                        server: AWAY,
                        range: of,
                        last_index: index,
                        ..
                    } => of == range && index >= committed,
                    _ => false,
                });
                (range, has.map(|record| record.at.duration_since(since)))
            })
            .collect();
    }

    let records = sim.trace();
    let taken = |records: &[TraceRecord]| {
        let copies = records.iter().filter_map(|record| match record.event {
            TraceEvent::RaftSnapshot {
                server,
                range,
                taken: true,
                ..
            } if range >= FIRST_RANGE => Some((server, range)),
            _ => None,
        });
        copies.collect()
    };
    let installs = records[start..].iter().filter_map(|record| {
        // A start states its last record again, and what it states ends where the log did.
        match record.event {
            TraceEvent::RaftSnapshot {
                server: AWAY,
                range,
                last_index,
                taken: false,
                ..
            } if last_index > before.last(AWAY, range) => Some(range),
            _ => None,
        }
    });
    let all = Logs::of(&records);
    let while_there = Logs::of(&records[..gone]);
    Copies {
        seed,
        restarted,
        variants: setup.variants,
        early: taken(&records[..start]),
        late: taken(&records[start..]),
        installed: installs.collect(),
        back,
        for_nobody: all.for_nobody,
        overdue: before.not_cut(),
        at_a_cut,
        written,
        unrecorded: unrecorded(&records, start, if restarted { 1 } else { AWAY }),
        most: (while_there.most, before.most, all.most),
        records,
    }
}

/// Whether a server cuts a log here.
fn cuts(record: &TraceRecord) -> bool {
    matches!(record.event, TraceEvent::RaftCompacted { .. })
}

/// Runs on to the end of the step in which a server cuts a log, for [`CUTS`] at most, and says whether one did.
fn runs_to_a_cut(sim: &mut Sim) -> bool {
    let since = sim.now();
    let mut seen = sim.trace_len();
    while sim.now().duration_since(since) < CUTS && sim.run_steps(1) > 0 {
        let came = sim.trace_from(seen);
        seen += came.len();
        if came.iter().any(cuts) {
            return true;
        }
    }
    false
}

/// The logs that were cut before `start` further than the record reaches that their server states as it
/// starts again behind it: whose, and of which range. The servers from `first` on do. What a log has
/// lost is gone from the disk with the next write, and a store whose log starts behind its record does not open.
fn unrecorded(records: &[TraceRecord], start: usize, first: u64) -> Vec<(u64, u64)> {
    let (before, after) = records.split_at(start);
    let mut cut = BTreeMap::new();
    for record in before {
        if let TraceEvent::RaftCompacted {
            server,
            range,
            through,
        } = record.event
        {
            cut.insert((server, range), through);
        }
    }
    let mut stated = BTreeMap::new();
    let mut unrecorded = Vec::new();
    for record in after {
        match record.event {
            TraceEvent::RaftSnapshot {
                server,
                range,
                last_index,
                ..
            } => {
                stated.entry((server, range)).or_insert(last_index);
            }
            // A start states the record first, and then where the server goes on.
            TraceEvent::RaftRecovered { server, range, .. } if server >= first => {
                let key = (server, range);
                let reaches = stated.get(&key).copied().unwrap_or(0);
                if cut.remove(&key).is_some_and(|through| reaches < through) {
                    unrecorded.push(key);
                }
            }
            _ => {}
        }
    }
    unrecorded
}

/// What a trace says of the logs of the user ranges.
#[derive(Clone, Debug, Default)]
struct Logs {
    /// By server and range: the last index that was cut, and the last one of the log.
    of: BTreeMap<(u64, u64), (u64, u64)>,
    /// The highest index that was committed in each range.
    committed: BTreeMap<u64, u64>,
    /// Of each log the entries that hold no value: the first one of each term, which its leader
    /// appends as it takes office. The bound on the bytes counts it as [`ENTRY_COST`] alone.
    bare: BTreeMap<(u64, u64), BTreeSet<u64>>,
    /// By range and term: the index at which the term begins.
    terms: BTreeMap<(u64, u64), u64>,
    /// The most entries that one of them held.
    most: u64,
    /// See [`Copies::for_nobody`].
    for_nobody: Vec<(u64, u64)>,
    /// What each server has applied of each range, and whether every server is there still.
    applied: BTreeMap<(u64, u64), u64>,
    one_is_away: bool,
    /// Since when the logs are due that are due now, and since when each was that was due once.
    due: BTreeMap<(u64, u64), Instant>,
    were_due: Vec<((u64, u64), Instant)>,
    /// What each core did, and when it decided so.
    did: BTreeMap<(u64, u64), Did>,
}

/// What one core did, in the order of the trace. Of each thing: when it was decided.
#[derive(Clone, Debug, Default)]
struct Did {
    /// And when the persist behind which it was traced had ended.
    steps: Vec<(Instant, Instant)>,
    cuts: Vec<(Instant, Instant)>,
    /// And the index.
    commits: Vec<(Instant, u64)>,
    /// And the index. These are of the `apply` task and not of the core.
    applies: Vec<(Instant, u64)>,
}

impl Did {
    /// Whether the log that was due at `since` was cut in time ([`Logs::not_cut`]), or the trace
    /// does not say so.
    fn cut_in_time(&self, since: Instant) -> bool {
        let asked = since + SOON;
        let by_then = self.commits.iter().filter(|&&(at, _)| at <= asked);
        let committed = by_then.map(|&(_, index)| index).max().unwrap_or(0);
        let mut applies = self.applies.iter();
        let Some(&(begins, _)) = applies.find(|&&(_, index)| index > committed) else {
            return true;
        };
        let out = |&&(from, until): &&(Instant, Instant)| from <= begins && begins < until;
        let ends = self.steps.iter().filter(out).map(|&(_, until)| until).max();
        let ends = ends.unwrap_or(begins);
        // A core writes one thing after the other. So once it has written what it decided later, the
        // trace has everything that it decided until then.
        let mut cuts = self.cuts.iter().filter(|&&(_, at)| at > since);
        cuts.any(|&(decided, _)| decided <= ends)
            || self.steps.iter().all(|&(from, _)| from <= ends)
    }
}

impl Logs {
    fn of(records: &[TraceRecord]) -> Self {
        let mut logs = Self::default();
        for record in records {
            let step = (record.decided, record.at);
            let (server, range, cut, last) = match record.event {
                TraceEvent::NodeCrashed { .. } => {
                    logs.one_is_away = true;
                    logs.due.clear();
                    continue;
                }
                TraceEvent::RaftApply {
                    server,
                    range,
                    index,
                    ..
                } => {
                    logs.applied.insert((server, range), index);
                    let did = logs.did.entry((server, range)).or_default();
                    did.applies.push((record.decided, index));
                    logs.look(range, record.at);
                    continue;
                }
                TraceEvent::RaftTerm { server, range, .. }
                | TraceEvent::RaftVote { server, range, .. } => {
                    let did = logs.did.entry((server, range)).or_default();
                    did.steps.push(step);
                    continue;
                }
                TraceEvent::RaftAppend {
                    server,
                    range,
                    index,
                    entry_term,
                    ..
                } => {
                    let begins = *logs.terms.entry((range, entry_term)).or_insert(index);
                    let bare = logs.bare.entry((server, range)).or_default();
                    if begins == index {
                        bare.insert(index);
                    } else {
                        bare.remove(&index);
                    }
                    (server, range, 0, Some(index))
                }
                TraceEvent::RaftTruncate {
                    server,
                    range,
                    from_index,
                    ..
                } => (server, range, 0, Some(from_index - 1)),
                TraceEvent::RaftCompacted {
                    server,
                    range,
                    through,
                } => (server, range, through, None),
                TraceEvent::RaftSnapshot {
                    server,
                    range,
                    last_index,
                    taken: false,
                    ..
                } => (server, range, last_index, None),
                TraceEvent::RaftSnapshot {
                    server,
                    range,
                    taken: true,
                    ..
                } if range >= FIRST_RANGE => {
                    let starts = logs.of.get(&(server, range)).map_or(0, |log| log.0);
                    if (1..=SERVERS).all(|other| logs.last(other, range) >= starts) {
                        logs.for_nobody.push((server, range));
                    }
                    continue;
                }
                TraceEvent::RaftCommit {
                    server,
                    range,
                    index,
                    ..
                } if range >= FIRST_RANGE => {
                    let did = logs.did.entry((server, range)).or_default();
                    did.steps.push(step);
                    did.commits.push((record.decided, index));
                    let committed = logs.committed.entry(range).or_default();
                    *committed = index.max(*committed);
                    continue;
                }
                _ => continue,
            };
            if range < FIRST_RANGE {
                continue;
            }
            let log = logs.of.entry((server, range)).or_default();
            log.0 = log.0.max(cut);
            log.1 = last.unwrap_or(log.1).max(log.0);
            logs.most = logs.most.max(log.1 - log.0);
            let did = logs.did.entry((server, range)).or_default();
            did.steps.push(step);
            if cut > 0 {
                did.cuts.push(step);
                // What is over the bound behind a cut needs a record of its own.
                logs.due.remove(&(server, range));
            }
            logs.look(range, record.at);
        }
        logs
    }

    /// Looks which logs of `range` are due to be cut at `now`: those that hold more than [`BOUND`] values
    /// and of which every server has applied something, for nobody needs that any more. While a server
    /// is away they are those that hold more than [`BOUND_FOR_ONE_AWAY`].
    fn look(&mut self, range: u64, now: Instant) {
        let applied = |server| self.applied.get(&(server, range)).copied().unwrap_or(0);
        let by_all = (1..=SERVERS).map(applied).min().unwrap_or(0);
        for server in 1..=SERVERS {
            let key = (server, range);
            let (cut, last) = self.of.get(&key).copied().unwrap_or_default();
            let held = |&&at: &&u64| cut < at && at <= last;
            let bare = self.bare.get(&key).into_iter().flatten();
            let values = last - cut - bare.filter(held).count() as u64;
            let (bound, passed) = if self.one_is_away {
                (BOUND_FOR_ONE_AWAY, applied(server))
            } else {
                (BOUND, by_all)
            };
            if values <= bound {
                self.due.remove(&key);
            } else if passed > cut
                && let Entry::Vacant(free) = self.due.entry(key)
            {
                free.insert(now);
                self.were_due.push((key, now));
            }
        }
    }

    /// The logs that were due and were not cut in time.
    ///
    /// The server asks for a record [`SOON`]. The record is a job of the `apply` task behind what
    /// was committed by then. So it is on the disk once the first entry that was committed later begins
    /// to be applied, and the core has the word of it. It steps that word first when the one persist
    /// ends that can be out then (SHARD.md §4), and cuts the log in that step. How long all this
    /// takes is the disk's affair, and so is what comes in meanwhile: the check has no number for it.
    fn not_cut(&self) -> Vec<(u64, u64)> {
        let late = |&&(key, since): &&((u64, u64), Instant)| !self.did[&key].cut_in_time(since);
        self.were_due
            .iter()
            .filter(late)
            .map(|&(key, _)| key)
            .collect()
    }

    /// The last index that `server` holds of `range`.
    fn last(&self, server: u64, range: u64) -> u64 {
        self.of.get(&(server, range)).map_or(0, |log| log.1)
    }
}
