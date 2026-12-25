//! Voters that joined reach each other without range 0 (SHARD.md §7; D-NNN, issue #320).
//!
//! No configuration file names nodes 4 and 5. Range 0 does, and the configuration of a range
//! that takes one of them on carries its address. These runs take range 0's leader away and
//! start two voters of a range again, each on its own store. The two hold all of the range's
//! log and are most of its voters, so they elect a leader, if each can reach the other. All
//! that says where a node is then is the configuration on the two.
//!
//! No message is lost at random, as in [`super::placeholder`].
// D-NNN

use std::time::Duration;

use ananke_env::TraceEvent;
use ananke_env::sim::TraceRecord;
use ananke_raft::apply::Command;
use ananke_shard::range_variant::RangeVariants;

use super::placeholder::{HOLDER, LEADER, PLACED, Run, asks_for, sound};
use super::{FIRST_RANGE, NODES, ROOT_RANGE};
use crate::raft::{self, server_addr};

/// The range these runs are about.
const RANGE: u64 = FIRST_RANGE;
/// Where [`Outage::AllDown`] splits it.
const SPLIT_KEY: &str = "k1";
/// How long a node that starts again was down.
const DOWN: Duration = Duration::from_millis(300);
/// How long the nodes have to settle after a step that the run does not wait for.
const SETTLES: Duration = Duration::from_secs(1);
/// How long the two voters have to elect a leader: more than ten elections.
const HOLD: Duration = Duration::from_secs(5);

/// How range 0 is left without a leader.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outage {
    /// Two bootstrap nodes lose their stores and are re-seeded, and the third starts again.
    /// Every node is up. A re-seeded voter does not campaign, and the third is one of three.
    NobodyMayLead,
    /// Every bootstrap node is down. The range was split before, so its right half has to
    /// elect too, on the configuration that the split's apply wrote.
    AllDown,
}

/// One run: two voters of a range start again while range 0 has no leader.
#[derive(Clone, Debug)]
pub struct Restarted {
    /// The seed.
    pub seed: u64,
    /// The run's trace.
    pub records: Vec<TraceRecord>,
    /// Where the two start again.
    from: usize,
    /// The two.
    up: [u64; 2],
    /// The ranges that they are most of the voters of.
    ranges: Vec<u64>,
    /// How many voters the run took on at least, for check 13.
    taken_on: usize,
}

/// Nodes 4 and 5 start again in `outage`, every node under `variants`, for `seed`. The range's
/// third voter is a bootstrap node.
///
/// # Errors
///
/// What of this did not come about, with the seed.
pub fn restarted(seed: u64, outage: Outage, variants: RangeVariants) -> Result<Restarted, String> {
    let mut run = Run::fed_by_snapshots(seed, HOLDER, variants)?;
    let stay = raft::leader_of_range(&run.cluster.sim, RANGE);
    run.place(RANGE, stay, LEADER)?;
    let mut ranges = vec![RANGE];
    match outage {
        Outage::NobodyMayLead => {
            let second = stay % NODES + 1;
            let third = second % NODES + 1;
            for (id, lost) in [(stay, true), (second, true), (third, false)] {
                run.crash(id);
                run.sim().run_for(DOWN);
                run.restart(id, lost, |_| {});
                run.sim().run_for(SETTLES);
            }
        }
        Outage::AllDown => {
            let (right, _) = run.split(RANGE, SPLIT_KEY, [stay, LEADER, HOLDER])?;
            ranges.push(right);
            (1..=NODES).for_each(|id| run.crash(id));
        }
    }
    Ok(start_again(run, seed, [LEADER, HOLDER], ranges, PLACED))
}

/// Crashes the nodes of `up`, starts them again and gives them [`HOLD`].
fn start_again(
    mut run: Run,
    seed: u64,
    up: [u64; 2],
    ranges: Vec<u64>,
    taken_on: usize,
) -> Restarted {
    up.into_iter().for_each(|id| run.crash(id));
    run.sim().run_for(DOWN);
    let from = run.sim().trace_len();
    for id in up {
        run.restart(id, false, |_| {});
    }
    run.sim().run_for(HOLD);
    Restarted {
        seed,
        records: run.sim().trace(),
        from,
        up,
        ranges,
        taken_on,
    }
}

/// A joint entry that is taken back, and the same change once more, for `seed`.
///
/// The range's leader has looked node 4 up for another range. It is cut off with node 4 from
/// the other two bootstrap nodes, and is asked to take node 4 on. Node 4 catches up, and the
/// joint entry stays on the two of them. The others elect a leader, the cut heals, and the
/// new leader's log replaces the entry. The change is asked for again and goes through. Then
/// the other two bootstrap nodes crash, and the old leader and node 4 start again.
///
/// # Errors
///
/// What of this did not come about, with the seed.
pub fn taken_back(seed: u64) -> Result<Restarted, String> {
    let mut run = Run::fed_by_snapshots(seed, HOLDER, RangeVariants::correct())?;
    let old = raft::leader_of_range(&run.cluster.sim, RANGE);
    let next = old % NODES + 1;
    let last = next % NODES + 1;
    let voters = [old, next, LEADER];
    run.lead(RANGE + 1, old, [1, 2, 3])?;
    run.change(RANGE + 1, voters)?;

    let [cut_off, others] = [[old, LEADER], [next, last]].map(|side| side.map(|id| run.node(id)));
    run.sim().partition(&cut_off, &others);
    let from = run.done(
        RANGE,
        Command::Change {
            voters: voters.to_vec(),
        },
    )?;
    let on_old = |record: &TraceRecord, joint: bool| {
        matches!(record.event, TraceEvent::RaftConfig { server, range: RANGE, joint: of, .. }
            if server == old && of == joint)
    };
    let joint = run.until(from, "the old leader made no joint entry", |record| {
        on_old(record, true)
    })?;
    run.until(joint, "the others elected no leader", |record| {
        matches!(record.event, TraceEvent::RaftLeader { server, range: RANGE, .. }
            if server == next || server == last)
    })?;
    run.sim().heal();
    run.until(joint, "the joint entry was not taken back", |record| {
        on_old(record, false)
    })?;
    run.change(RANGE, voters)?;
    run.sim().run_for(SETTLES);
    [next, last].into_iter().for_each(|id| run.crash(id));
    Ok(start_again(run, seed, [old, LEADER], vec![RANGE], 2))
}

impl Restarted {
    /// The correct nodes' verdict: sound as a whole, check 25 among the checks, and one of the
    /// two leads each range again. Neither asked range 0 for the other's address, and range 0
    /// elected nobody. How long each range took.
    ///
    /// # Errors
    ///
    /// The first clause that does not hold, with the seed.
    pub fn check(&self) -> Result<Vec<Duration>, String> {
        let seed = self.seed;
        sound(seed, &self.records, self.taken_on)?;
        let asked = self.lookups();
        if asked > 0 {
            return Err(format!(
                "seed {seed}: the two asked range 0 for each other's address {asked} times"
            ));
        }
        self.range_0_has_no_leader()?;
        let elected = self.ranges.iter().map(|range| {
            self.elected(*range)
                .ok_or_else(|| format!("seed {seed}: range {range} elected nobody in {HOLD:?}"))
        });
        elected.collect()
    }

    /// The verdict on a variant's run, `Ok` where it is caught: neither of the two is elected
    /// in any of the ranges, each dropped a request to the other and asked range 0 in vain,
    /// and check 25 is the first check to fail. Its words.
    ///
    /// # Errors
    ///
    /// What else the run did, with the seed.
    pub fn caught(&self) -> Result<String, String> {
        let seed = self.seed;
        self.range_0_has_no_leader()?;
        for &range in &self.ranges {
            if let Some(after) = self.elected(range) {
                return Err(format!(
                    "seed {seed}: range {range} has a leader after {after:?}"
                ));
            }
            for (one, two) in self.pairs() {
                let dropped = self.records[self.from..].iter().any(|record| {
                    record.event
                        == TraceEvent::FrameUnrouted {
                            server: one,
                            range,
                            to: two,
                            answer: false,
                        }
                });
                if !dropped {
                    return Err(format!(
                        "seed {seed}: node {one} dropped no request of range {range} to node {two}"
                    ));
                }
            }
        }
        if self.lookups() == 0 {
            return Err(format!(
                "seed {seed}: neither asked for the other's address"
            ));
        }
        match sound(seed, &self.records, self.taken_on) {
            Err(why) if why.contains(" has no address of server ") => Ok(why),
            other => Err(format!(
                "seed {seed}: check 25 did not come first: {other:?}"
            )),
        }
    }

    /// The two, each with the other.
    fn pairs(&self) -> [(u64, u64); 2] {
        let [one, two] = self.up;
        [(one, two), (two, one)]
    }

    /// How long after the start one of the two was elected leader of `range`.
    fn elected(&self, range: u64) -> Option<Duration> {
        let records = &self.records[self.from..];
        let led = records.iter().find(|record| {
            matches!(record.event, TraceEvent::RaftLeader { server, range: of, .. }
                if of == range && self.up.contains(&server))
        });
        led.map(|record| record.at.duration_since(records[0].at))
    }

    /// The times that one of the two asked range 0 where the other is.
    fn lookups(&self) -> usize {
        let records = self.records[self.from..].iter();
        let sent = records.filter_map(|record| match &record.event {
            TraceEvent::MessageSent { from, payload, .. } => Some((from, payload)),
            _ => None,
        });
        sent.filter(|(from, payload)| {
            self.pairs()
                .iter()
                .any(|(one, two)| **from == server_addr(*one) && asks_for(payload, *two))
        })
        .count()
    }

    fn range_0_has_no_leader(&self) -> Result<(), String> {
        let led = self.records[self.from..].iter().any(|record| {
            matches!(
                record.event,
                TraceEvent::RaftLeader {
                    range: ROOT_RANGE,
                    ..
                }
            )
        });
        if led {
            return Err(format!("seed {}: range 0 elected a leader", self.seed));
        }
        Ok(())
    }
}
