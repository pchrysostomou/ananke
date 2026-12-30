//! A server goes away for long and comes back, and its ranges are copied for it then and not
//! before (RAFT.md §1).
//!
//! Three servers of six replicas, as in [`mod@crate::reseed`], and a writer of large values for
//! each user range. They run with [`copies_on_demand`](ananke_raft::core::RaftConfig::copies_on_demand):
//! each cuts its logs by records.
//! Server [`AWAY`] goes away, and the writes go on until every log is cut past what it holds. Then
//! it comes back. In half of the runs the two others start again at that moment, so whoever leads
//! has a record on its disk and no copy.
//!
//! [`Copies`] says who copied a range before that moment and after it, how long the server that
//! came back needed until it had everything that was committed at its start, and how many entries a
//! log held at most.
// D-301: a copy is taken when one has to be sent.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::sim::{Sim, TraceRecord};
use ananke_env::{Environment, NodeId, TraceEvent};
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
/// How many entries of these values are the bound on the bytes.
pub const BOUND: u64 = LOG_BYTES / (VALUE as u64 + ENTRY_COST);
/// How much the engine of a server collects before it writes a table, and how long a segment of its
/// log is. In [`mod@crate::reseed`] that is 16 KiB, which four of these values fill. The flusher would
/// have work without a pause then, and a take waits for a pause.
pub const MEMTABLE: u64 = 256 << 10;
/// How many entries may come between the moment at which a log passes a bound and its cut: a record
/// is written first, and a write of each round trip comes meanwhile.
pub const MEANWHILE: u64 = 8;
/// The longest that the server which came back may need for all its ranges.
pub const BACK: Duration = Duration::from_secs(4);

/// How long the three servers run before anything happens.
const BEFORE: Duration = Duration::from_secs(3);
/// How long the server is away.
const GONE: Duration = Duration::from_secs(6);
/// The longest that the run waits for it, and the slice in which it waits.
const AFTER: Duration = Duration::from_secs(10);
const SLICE: Duration = Duration::from_millis(50);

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
    /// The user ranges of which the server installed a copy after it came back.
    pub installed: BTreeSet<u64>,
    /// For each user range: how long after its start the server that was away had all that was
    /// committed at that moment. `None` if it never had.
    pub back: BTreeMap<u64, Option<Duration>>,
    /// The most entries that a log of a user range held while every server was there, and while one
    /// was away or coming back.
    pub most: (u64, u64),
    /// The run.
    pub records: Vec<TraceRecord>,
}

impl Copies {
    /// The figures of the run, in one line.
    #[must_use]
    pub fn figures(&self) -> String {
        format!(
            "seed {}, the others start again: {}; {} copies while nobody could take one, then {} \
             for {} ranges; back after {:?}; a log held {} entries, and {} with one away",
            self.seed,
            self.restarted,
            self.early.len(),
            self.late.len(),
            self.installed.len(),
            self.back.values().max(),
            self.most.0,
            self.most.1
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
        let slow = |back: &Option<Duration>| back.is_none_or(|took| took > BACK);
        if let Some((range, _)) = self.back.iter().find(|(_, back)| slow(back)) {
            return fail(format!(
                "server {AWAY} has not all of range {range} {BACK:?} after its start"
            ));
        }
        let copied: BTreeSet<u64> = self.late.iter().map(|(_, range)| *range).collect();
        if copied.is_empty() || copied != self.installed {
            return fail(format!(
                "copied were {copied:?} and installed {:?}",
                self.installed
            ));
        }
        if self.most.0 > BOUND + MEANWHILE || self.most.1 > STREAM_ROOM * BOUND + MEANWHILE {
            return fail("a log outgrew its bound".to_owned());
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
        most: (while_there.most, all.most),
        records,
    }
}

/// What a trace says of the logs of the user ranges.
#[derive(Clone, Debug, Default)]
struct Logs {
    /// By server and range: the last index that was cut, and the last one of the log.
    of: BTreeMap<(u64, u64), (u64, u64)>,
    /// The highest index that was committed in each range.
    committed: BTreeMap<u64, u64>,
    /// The most entries that one of them held.
    most: u64,
}

impl Logs {
    fn of(records: &[TraceRecord]) -> Self {
        let mut logs = Self::default();
        for record in records {
            let (server, range, cut, last) = match record.event {
                TraceEvent::RaftAppend {
                    server,
                    range,
                    index,
                    ..
                } => (server, range, 0, Some(index)),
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
                TraceEvent::RaftCommit { range, index, .. } if range >= FIRST_RANGE => {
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
        }
        logs
    }

    /// The last index that `server` holds of `range`.
    fn last(&self, server: u64, range: u64) -> u64 {
        self.of.get(&(server, range)).map_or(0, |log| log.1)
    }
}
