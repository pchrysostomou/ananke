//! A voter that was away while a server joined its range answers that server (SHARD.md §5;
//! D-224, issue #320).
//!
//! The range moves from the bootstrap nodes to two of them and node 4, while one of the two is
//! cut off. That one keeps the configuration from before, which does not name node 4, and no
//! file names it. Then the other two bootstrap nodes crash, so range 0 has no leader and nobody
//! can tell where node 4 is. The voter that lags and node 4 are most of the range's voters. Only
//! node 4 can be elected, since its log is ahead, and it needs the answers of the other.
//!
//! No message is lost at random, as in [`super::placeholder`].
// D-224

use std::collections::BTreeSet;
use std::time::Duration;

use ananke_env::TraceEvent;
use ananke_env::sim::TraceRecord;
use ananke_raft::client::Command;
use ananke_shard::range_variant::RangeVariants;

use super::placeholder::{LEADER, Run, sound};
use super::{FIRST_RANGE, NODES, ROOT_RANGE};
use crate::raft;

/// The range these runs are about.
const RANGE: u64 = FIRST_RANGE;
/// How long the voter that lags is down before it starts again.
const DOWN: Duration = Duration::from_millis(300);
/// How long the change has to reach node 4 before the others go down.
const SETTLES: Duration = Duration::from_secs(2);
/// How long the two have to elect a leader: more than ten elections.
const HOLD: Duration = Duration::from_secs(5);

/// One run: node 4 asks for the vote of a voter that has not heard of it.
#[derive(Clone, Debug)]
pub struct Lagging {
    /// The seed.
    pub seed: u64,
    /// The run's trace.
    pub records: Vec<TraceRecord>,
    /// Where the voter that lags starts again. Node 4 runs on.
    from: usize,
    /// The voter that lags, a bootstrap node.
    behind: u64,
    /// Whether the majority rule calls the range live at the end.
    live: bool,
}

/// The run for `seed`, with every node under `variants`.
///
/// # Errors
///
/// What of this did not come about, with the seed.
pub fn lagging(seed: u64, variants: RangeVariants) -> Result<Lagging, String> {
    let mut run = Run::fed_by_snapshots(seed, LEADER, variants)?;
    let stay = raft::leader_of_range(&run.cluster.sim, RANGE);
    let behind = stay % NODES + 1;
    let leaves = behind % NODES + 1;
    let cut = run.cluster.node(behind).0;
    run.cluster.isolate(cut);
    let voters = vec![stay, behind, LEADER];
    let answer = run.cluster.call(RANGE, Command::Change { voters });
    let done = ananke_raft::client::Reply::Outcome(ananke_raft::apply::Outcome::Done);
    if answer != done {
        return run.not_built(format!("the change was answered {answer:?}"));
    }
    run.sim().run_for(SETTLES);
    for id in [stay, leaves, behind] {
        run.crash(id);
    }
    run.sim().heal();
    run.sim().run_for(DOWN);
    let from = run.sim().trace_len();
    run.restart(behind, false, |_| {});
    let healed = run.sim().now();
    run.sim().run_for(HOLD);
    let sim = &run.cluster.sim;
    let records = sim.trace();
    let report = raft::Report::over_a_run(raft::Run {
        seed,
        variants: ananke_raft::core::Variants::correct(),
        policy: sim.policy(),
        header: sim.run_header(),
        last_heal: healed,
        ended: sim.now(),
        isolations: Vec::new(),
        history: crate::lin::History::from_trace(&records),
        clients: raft::ClientStats::default(),
        ranges: raft::Cluster::Node.hosted(),
        key_range: super::range_of_key,
        stopped: None,
        records: records.clone(),
    });
    Ok(Lagging {
        seed,
        live: report.ranges_with_a_majority_up().contains(&RANGE),
        records,
        from,
        behind,
    })
}

impl Lagging {
    /// The correct nodes' verdict: sound as a whole, check 25 among the checks, and node 4 leads
    /// the range though range 0 elects nobody. The voter that lags has sent its answers to a
    /// pre-vote, to a vote and to an append back to where they came from, and it has asked
    /// range 0 for the address. The majority rule calls the range live, and it is. How long the
    /// election took.
    ///
    /// # Errors
    ///
    /// The first clause that does not hold, with the seed.
    pub fn check(&self) -> Result<Duration, String> {
        let seed = self.seed;
        sound(seed, &self.records, 1)?;
        self.built()?;
        let kinds = self.returned();
        let all: BTreeSet<&str> = [
            "pre-vote-response",
            "request-vote-response",
            "append-entries-response",
        ]
        .into();
        if kinds != all {
            return Err(format!(
                "seed {seed}: node {} sent back {kinds:?} and not {all:?}",
                self.behind
            ));
        }
        self.elected()
            .ok_or_else(|| format!("seed {seed}: range {RANGE} elected nobody in {HOLD:?}"))
    }

    /// The verdict on `UnroutedAnswerDropped`'s run, `Ok` where it is caught: nobody is elected
    /// in a range that the majority rule calls live, and check 25 is the first check to fail,
    /// at an answer that the voter that lags dropped. Its words.
    ///
    /// # Errors
    ///
    /// What else the run did, with the seed.
    pub fn caught(&self) -> Result<String, String> {
        let seed = self.seed;
        self.built()?;
        if let Some(after) = self.elected() {
            return Err(format!("seed {seed}: a leader after {after:?}"));
        }
        let kinds = self.returned();
        if !kinds.is_empty() {
            return Err(format!("seed {seed}: {kinds:?} went back"));
        }
        let dropped = format!(
            "server {} has no address of server {LEADER}, which asked it about range {RANGE}: it \
             dropped the answer",
            self.behind
        );
        match sound(seed, &self.records, 1) {
            Err(why) if why.contains(&dropped) => Ok(why),
            other => Err(format!(
                "seed {seed}: check 25 did not come first: {other:?}"
            )),
        }
    }

    /// That the run is about what it says: range 0 elects nobody, no configuration on the voter
    /// that lags names node 4 when it starts, and the rule calls the range live.
    fn built(&self) -> Result<(), String> {
        let seed = self.seed;
        let after = &self.records[self.from..];
        let led = after.iter().any(|record| {
            matches!(
                record.event,
                TraceEvent::RaftLeader {
                    range: ROOT_RANGE,
                    ..
                }
            )
        });
        if led {
            return Err(format!("seed {seed}: range 0 elected a leader"));
        }
        let started = after.iter().find_map(|record| match &record.event {
            TraceEvent::RaftConfig {
                server,
                range: RANGE,
                old,
                new,
                ..
            } if *server == self.behind => Some(old.iter().chain(new).any(|v| *v == LEADER)),
            _ => None,
        });
        if started != Some(false) {
            return Err(format!(
                "seed {seed}: the voter that lags knows node {LEADER} at its start: {started:?}"
            ));
        }
        if !self.live {
            return Err(format!("seed {seed}: the majority rule excuses the range"));
        }
        Ok(())
    }

    /// The kinds of the answers about the range that the voter that lags sent back to node 4.
    fn returned(&self) -> BTreeSet<&'static str> {
        let after = self.records[self.from..].iter();
        after
            .filter_map(|record| match record.event {
                TraceEvent::AnswerReturned {
                    server,
                    range: RANGE,
                    to: LEADER,
                    kind,
                } if server == self.behind => Some(kind),
                _ => None,
            })
            .collect()
    }

    /// How long after the start node 4 was elected.
    fn elected(&self) -> Option<Duration> {
        let after = &self.records[self.from..];
        let led = after.iter().find(|record| {
            matches!(
                record.event,
                TraceEvent::RaftLeader {
                    server: LEADER,
                    range: RANGE,
                    ..
                }
            )
        });
        led.map(|record| record.at.duration_since(after[0].at))
    }
}
