//! A node of the program loses its engine and builds a new one, and then another one is away for good.
//!
//! Three nodes run what `ananke-server node` runs, by the file that the seed draws, under the program's clients. The
//! engine of node 3 is damaged while it is down, so it starts on a new one. Once the leader of each range has told it
//! that its loss is settled, the node that leads the user range goes away and does not come back. What is left of each
//! range is one voter that never lost anything and the one that did. Each range that the third led needs a leader that
//! both of them elect, so the store that was built after the loss has to vote. Where it never does, the user range
//! stands still for good.
//!
//! The clients write and read all the while. At the end each reads every key, so a write that a client was told is done
//! and that is gone is in the history that [`lin::check`] judges.
// D-316

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_client::{Client, ClientConfig};
use ananke_env::moirae::Export;
use ananke_env::sim::{RunHeader, Sim, SimConfig, SimEnv, TraceRecord};
use ananke_env::{Clock, Environment, File, FileSystem, NodeId, OpenOptions, Rng, TraceEvent};
use ananke_raft::ServerId;
use ananke_raft::core::Variants;
use ananke_raft::invariants::{no_vote_after_a_loss, votes_again_behind_a_fence};
use ananke_server::settings::Settings;
use ananke_shard::identity::Variant;
use ananke_shard::server::ServerConfig;
use ananke_shard::system::FIRST_USER_RANGE;
use bytes::Bytes;

use super::{KEYS, NODES, addr, client_addr, file, pick, usual};
use crate::identity::{FOUNDING, found_by, founder};
use crate::{lin, tally};

pub mod resized;

/// The node that loses its engine.
const REBUILT: u64 = 3;
/// The clients of a run.
const CLIENTS: usize = 2;
/// How many election timeouts the cluster has at most for each step of the run.
const MOST: u32 = 200;

/// What the clients and the run tell each other.
#[derive(Default)]
struct Shared {
    stop: bool,
    ended: usize,
}

/// One client: it writes and reads until it is told to stop, and then reads every key until it has an answer.
async fn client(env: SimEnv, config: ClientConfig, think: Duration, shared: Arc<Mutex<Shared>>) {
    let mut client = Client::new(env.clone(), config).await.expect("a socket");
    let mut n = 0;
    while !tally(&shared).stop {
        let key = KEYS[pick(env.rng().below(KEYS.len() as u64))];
        let key = Bytes::from_static(key.as_bytes());
        let value = format!("{:?}-{n}", env.node()).into_bytes();
        // What came of it is in the trace.
        let _ = match env.rng().below(3) {
            0 => client.get(key).await.map(drop),
            _ => client.put(key, value.into()).await,
        };
        n += 1;
        let share = u32::try_from(env.rng().below(100)).expect("small");
        env.clock().sleep(think * share / 100).await;
    }
    for key in KEYS {
        let key = Bytes::from_static(key.as_bytes());
        while client.get(key.clone()).await.is_err() {
            env.clock().sleep(think).await;
        }
    }
    tally(&shared).ended += 1;
}

/// What the run has seen of the trace so far.
#[derive(Default)]
struct Seen {
    records: usize,
    /// Of each range the latest term that had a leader, and that leader.
    leaders: BTreeMap<u64, (u64, u64)>,
    /// The ranges whose replica on the rebuilt node was told that its loss is settled.
    settled: BTreeSet<u64>,
}

impl Seen {
    fn read(&mut self, sim: &Sim) {
        let fresh = sim.trace_from(self.records);
        self.records += fresh.len();
        for record in &fresh {
            match &record.event {
                TraceEvent::RaftLeader {
                    server,
                    range,
                    term,
                    ..
                } => {
                    let latest = self.leaders.entry(*range).or_default();
                    *latest = (*latest).max((*term, *server));
                }
                TraceEvent::RaftReseedSettled { server, range, .. } if *server == REBUILT => {
                    self.settled.insert(*range);
                }
                _ => {}
            }
        }
    }
}

/// `node` goes down for three times `timeout`, its engine is damaged, and it starts again.
fn loses_its_engine(
    sim: &mut Sim,
    node: NodeId,
    config: &ServerConfig,
    timeout: Duration,
    rules: Variant,
) {
    sim.crash(node);
    sim.run_for(timeout * 3);
    sim.restart(node);
    let (env, config) = (sim.env(node), config.clone());
    env.clone().spawn("node", async move {
        let current = config.engine.dir.join("CURRENT");
        let current = env.fs().open(&current, OpenOptions::new().write(true));
        let current = current.await.expect("the engine has one");
        let garbled = Bytes::from_static(b"nothing that an engine wrote");
        current.write_at(0, garbled).await.expect("written");
        current.sync().await.expect("synced");
        founder(env, config, FOUNDING, rules).await;
    });
}

/// What has to hold of any trace of such a run.
fn holds(records: &[TraceRecord]) -> Result<(), String> {
    crate::raft_checks(records, NODES, Variants::default())?;
    ananke_shard::invariants::all(records)?;
    no_vote_after_a_loss(crate::traced(records))?;
    votes_again_behind_a_fence(crate::traced(records))?;
    let history = lin::History::from_trace(records);
    lin::check(&history).map_err(|violation| violation.to_string())
}

/// What came of a run.
pub struct Report {
    /// The seed.
    pub seed: u64,
    /// The node that went away for good.
    pub away: u64,
    /// Whether each range told the rebuilt node in time that its loss is settled.
    pub settled: bool,
    /// Whether each client got its answers from the two that stayed, and read every key at the end.
    pub ended: bool,
    /// The ranges that the node led that went away, and those of them that have had a leader since then.
    pub ranges: (usize, usize),
    /// How often the vote of the rebuilt store elected the other one that stayed.
    pub elected: usize,
    /// How often the rebuilt store led.
    pub led: usize,
    /// The run's header.
    pub run: RunHeader,
    /// What was traced.
    pub records: Vec<TraceRecord>,
}

/// Runs `seed` on nodes that go by `rules`.
///
/// # Panics
///
/// If the settings do not fit, or a disk does not take what a start needs.
#[must_use]
pub fn run(seed: u64, rules: Variant) -> Report {
    let file = file(seed);
    let timeout = Duration::from_millis(file.election_timeout_ms);
    let mut config = SimConfig::new(seed);
    config.lean = crate::lean::chosen();
    config.net = usual();
    config.fs.latency_min = Duration::from_micros(100);
    config.fs.latency_max = Duration::from_millis(2);
    config.run_length_hint = SimConfig::run_length_hint_for(5, timeout * 40);
    let mut sim = Sim::with_panic_decoder(config, &ananke_shard::frame::studio);
    let nodes: Vec<NodeId> = (0..NODES).map(|_| sim.add_node()).collect();
    let configs = (1..=NODES).map(|id| {
        let own = Settings {
            id: ServerId(id),
            listen: addr(id),
            ..file.clone()
        };
        own.server_config().expect("the settings fit")
    });
    let configs: Vec<ServerConfig> = configs.collect();
    let shared = Arc::new(Mutex::new(Shared::default()));
    for i in 0..CLIENTS {
        let config = ClientConfig {
            patience: timeout * 10,
            named: true,
            ..ClientConfig::new(client_addr(i), file.cluster.nodes.clone())
        };
        let env = sim.add_node();
        let env = sim.env(env);
        let work = client(env.clone(), config, timeout / 5, shared.clone());
        env.spawn("client", work);
    }
    for (node, config) in nodes.iter().zip(&configs) {
        let (env, config) = (sim.env(*node), config.clone());
        env.clone().spawn("node", async move {
            let made = env.fs().create_dir_all(&config.engine.dir).await;
            made.expect("a directory");
            let written = found_by(env.clone(), &config, rules).await;
            written.expect("the disk takes it");
            founder(env, config, FOUNDING, rules).await;
        });
    }
    let mut seen = Seen::default();
    let until = |sim: &mut Sim, seen: &mut Seen, done: &dyn Fn(&Seen) -> bool| {
        (0..MOST).any(|_| {
            sim.run_for(timeout);
            seen.read(sim);
            done(seen)
        })
    };
    until(&mut sim, &mut seen, &|seen| {
        seen.leaders.contains_key(&FIRST_USER_RANGE)
    });
    sim.run_for(timeout * 10);

    let lost = &configs[pick(REBUILT - 1)];
    loses_its_engine(&mut sim, nodes[pick(REBUILT - 1)], lost, timeout, rules);
    let settled = until(&mut sim, &mut seen, &|seen| {
        seen.leaders
            .keys()
            .all(|range| seen.settled.contains(range))
    });

    // One of the two that lost nothing goes: the leader of the user range, or node 1 if the rebuilt one leads it.
    let leads = seen.leaders.get(&FIRST_USER_RANGE).map_or(1, |(_, on)| *on);
    let away = if leads == REBUILT { 1 } else { leads };
    let led_by_it = seen.leaders.iter().filter(|(_, (_, on))| *on == away);
    let left: BTreeMap<u64, u64> = led_by_it
        .map(|(range, (term, _))| (*range, *term))
        .collect();
    let alone = sim.trace_len();
    sim.crash(nodes[pick(away - 1)]);
    sim.run_for(timeout * 40);
    tally(&shared).stop = true;
    let ended = until(&mut sim, &mut seen, &|_| tally(&shared).ended == CLIENTS);
    let again = left
        .iter()
        .filter(|(range, term)| seen.leaders[*range].0 > **term);
    let ranges = (left.len(), again.count());

    let (run, records) = (sim.run_header(), sim.trace());
    let mut votes = BTreeSet::new();
    let (mut elected, mut led) = (0, 0);
    for record in &records[alone..] {
        match &record.event {
            TraceEvent::RaftVote {
                server: REBUILT,
                range,
                term,
                candidate,
                granted: true,
                pre: false,
            } => {
                votes.insert((*range, *term, *candidate));
            }
            TraceEvent::RaftLeader {
                server,
                range,
                term,
                ..
            } => {
                led += usize::from(*server == REBUILT);
                let by_it = votes.contains(&(*range, *term, *server));
                elected += usize::from(*server != REBUILT && by_it);
            }
            _ => {}
        }
    }
    Report {
        seed,
        away,
        settled,
        ended,
        ranges,
        elected,
        led,
        run,
        records,
    }
}

impl Report {
    /// The run in one line.
    #[must_use]
    pub fn figures(&self) -> String {
        format!(
            "seed {}: node {} away, {} of the {} ranges that it led have a leader again, elected {} by the rebuilt \
             store, which led {} times; ended: {}",
            self.seed, self.away, self.ranges.1, self.ranges.0, self.elected, self.led, self.ended
        )
    }

    /// What has to hold of a run.
    ///
    /// # Errors
    ///
    /// The first thing that does not.
    pub fn check(&self) -> Result<(), String> {
        let fail = |what: String| Err(format!("{what}: {}", self.figures()));
        let records = &self.records;
        holds(records).or_else(fail)?;
        let lost = |record: &TraceRecord| {
            matches!(
                &record.event,
                TraceEvent::RaftRefused {
                    server: REBUILT,
                    ..
                }
            )
        };
        if !records.iter().any(lost) {
            return fail("the engine was not lost".to_owned());
        }
        if !self.settled {
            return fail("a range did not settle the loss in time".to_owned());
        }
        if !self.ended || self.ranges.0 != self.ranges.1 {
            return fail("the two that stayed do not go on".to_owned());
        }
        Ok(())
    }

    /// The trace as moirae JSONL (D-052).
    ///
    /// # Panics
    ///
    /// If the records do not export, which the export's own tests exclude.
    #[must_use]
    pub fn jsonl(&self) -> String {
        let export = Export::new(&ananke_shard::frame::studio);
        let trace = self.run.to_moirae(&self.records, &export);
        trace.expect("the trace exports to moirae v2")
    }
}
