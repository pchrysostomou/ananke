//! Voters that joined reach each other without range 0 (SHARD.md §7; D-223, issue #320).
//!
//! No configuration file names nodes 4 and 5. Range 0 does, and the configuration of a range
//! that takes one of them on carries its address. These runs take range 0's leader away and
//! start two voters of a range again, each on its own store. The two hold all of the range's
//! log and are most of its voters, so they elect a leader, if each can reach the other. All
//! that says where a node is then is the configuration on the two.
//!
//! In [`fed_a_live_install`] one of the two is a bootstrap node, which was down while node 4
//! joined and learns of it from a snapshot. The two run on, or they start again as well: the
//! running node has the address from the snapshot, and one that starts has it from what the
//! install wrote to its disk.
//!
//! No message is lost at random, as in [`super::placeholder`].
// D-223

use std::collections::BTreeSet;
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{RangeCause, TraceEvent};
use ananke_shard::range_variant::RangeVariants;

use super::placeholder::{
    HOLDER, LEADER, PLACED, Run, asks_for, on, sound, told_by_a_snapshot_alone,
};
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
    /// The same, and the left half has moved off node 5 before. The right half is judged alone:
    /// the configuration that the split's apply wrote is the only one on node 4 that names
    /// node 5.
    RightHalfAlone,
}

/// What the two voters of [`fed_a_live_install`] do when the others go down.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TheTwo {
    /// Neither starts again, so nobody reads what the install wrote to the disk.
    RunOn,
    /// Both start again. What the install wrote is all that names node 4 on the one it fed.
    StartAgain,
}

/// One run: two voters of a range have to elect a leader while range 0 has none.
#[derive(Clone, Debug)]
pub struct Restarted {
    /// The seed.
    pub seed: u64,
    /// The run's trace.
    pub records: Vec<TraceRecord>,
    /// Where the two start again, or where the others go down if the two run on.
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
    restarted_on(seed, outage, variants, &[])
}

/// [`restarted`] while the operator changes the files: those of the bootstrap nodes name nodes
/// 4 and 5 already, and those of nodes 4 and 5 do not name each other yet. A bootstrap node
/// leads both changes, so the leader's own file has the address of each server that joins.
///
/// # Errors
///
/// What of this did not come about, with the seed.
pub fn restarted_where_the_leaders_file_names_them(
    seed: u64,
    variants: RangeVariants,
) -> Result<Restarted, String> {
    restarted_on(seed, Outage::NobodyMayLead, variants, &[LEADER, HOLDER])
}

fn restarted_on(
    seed: u64,
    outage: Outage,
    variants: RangeVariants,
    named: &[u64],
) -> Result<Restarted, String> {
    let mut run = Run::fed_and_naming(seed, HOLDER, variants, named)?;
    let stay = raft::leader_of_range(&run.cluster.sim, RANGE);
    run.place(RANGE, stay, LEADER)?;
    let mut ranges = vec![RANGE];
    let mut taken_on = PLACED;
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
        Outage::AllDown | Outage::RightHalfAlone => {
            let (right, _) = run.split(RANGE, SPLIT_KEY, [stay, LEADER, HOLDER])?;
            if outage == Outage::AllDown {
                ranges.push(right);
            } else {
                run.change(RANGE, [stay, stay % NODES + 1, LEADER])?;
                run.sim().run_for(SETTLES);
                ranges = vec![right];
                taken_on += 1;
            }
            (1..=NODES).for_each(|id| run.crash(id));
        }
    }
    let up = [LEADER, HOLDER];
    let from = start_again(&mut run, up);
    run.sim().run_for(HOLD);
    let run = Restarted {
        seed,
        records: run.sim().trace(),
        from,
        up,
        ranges,
        taken_on,
    };
    if outage == Outage::RightHalfAlone {
        run.one_configuration_names_node_5()?;
    }
    Ok(run)
}

/// Node 4 joins the range while one bootstrap voter of it is down. That one starts again on its
/// own store once the leader has compacted its log past the change. So its replica runs on the
/// configuration from before, and a snapshot replaces it where it runs. Then the other two
/// bootstrap nodes crash. The one that was fed and node 4 are most of the range's voters, and
/// `the_two` says whether they start again.
///
/// # Errors
///
/// What of this did not come about, with the seed.
pub fn fed_a_live_install(
    seed: u64,
    the_two: TheTwo,
    variants: RangeVariants,
) -> Result<Restarted, String> {
    let mut run = Run::fed_by_snapshots(seed, LEADER, variants)?;
    let stay = raft::leader_of_range(&run.cluster.sim, RANGE);
    let behind = stay % NODES + 1;
    run.crash(behind);
    run.change(RANGE, [stay, behind, LEADER])?;
    let changed = run.compact_past_the_change(RANGE)?;
    let back = run.restart(behind, false, |_| {});
    run.until(back, "the voter that was down was fed nothing", |record| {
        matches!(record.event, TraceEvent::RaftSnapshot {
            server, range: RANGE, last_index, taken: false, ..
        } if server == behind && last_index >= changed)
    })?;
    run.sim().run_for(SETTLES);
    let up = [behind, LEADER];
    let mut from = run.sim().trace_len();
    run.root_outage(behind);
    if the_two == TheTwo::StartAgain {
        from = start_again(&mut run, up);
    }
    run.sim().run_for(HOLD);
    let records = run.sim().trace();
    told_by_a_snapshot_alone(&records, back, (stay, behind), RANGE)
        .map_err(|why| format!("seed {seed}: {why}"))?;
    let made = records[back..].iter().any(|record| {
        on(record, behind)
            && matches!(
                record.event,
                TraceEvent::RangeCreated {
                    range: RANGE,
                    cause: RangeCause::Snapshot,
                    ..
                }
            )
    });
    if made {
        return run.not_built(format!("the snapshot made a new replica on node {behind}"));
    }
    Ok(Restarted {
        seed,
        records,
        from,
        up,
        ranges: vec![RANGE],
        taken_on: 1,
    })
}

/// Crashes the nodes of `up` and starts them again, each on its own store. Where the trace stood
/// when the first one started.
fn start_again(run: &mut Run, up: [u64; 2]) -> usize {
    up.into_iter().for_each(|id| run.crash(id));
    run.sim().run_for(DOWN);
    let from = run.sim().trace_len();
    for id in up {
        run.restart(id, false, |_| {});
    }
    from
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

    /// The verdict on a variant's run in which one of the two has the other's address from
    /// range 0, and the other has none: every range has a leader all the same. The one that has the
    /// address asks, and is answered where its requests came from (D-230). The words of check 25
    /// where the other asked too, since it dropped those requests; `None` where it had no time
    /// to ask and the run is sound.
    ///
    /// # Errors
    ///
    /// What else the run did, with the seed.
    // D-230
    pub fn led_by_the_one_that_knows(&self) -> Result<Option<String>, String> {
        let seed = self.seed;
        self.range_0_has_no_leader()?;
        for &range in &self.ranges {
            if self.elected(range).is_none() {
                return Err(format!(
                    "seed {seed}: range {range} elected nobody in {HOLD:?}"
                ));
            }
        }
        match sound(seed, &self.records, self.taken_on) {
            Ok(()) => Ok(None),
            Err(why) if why.contains(", a voter of range ") => Ok(Some(why)),
            Err(why) => Err(format!("{why}, and check 25 did not come first")),
        }
    }

    /// The verdict on a variant's run, `Ok` where it is caught: neither of the two is elected
    /// in any of the ranges, each dropped a request to the other and asked range 0 in vain,
    /// and check 25 is the first check to fail. Its words. A bootstrap node is in every node's
    /// file, so no request to it is dropped.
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
            for (one, two) in self.pairs().into_iter().filter(|(_, two)| *two > NODES) {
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

    /// That node 4 has one configuration that names node 5 from its start on, and that it is the
    /// one of the range that is judged.
    fn one_configuration_names_node_5(&self) -> Result<(), String> {
        let records = self.records[self.from..].iter();
        let naming = records.filter_map(|record| match &record.event {
            TraceEvent::RaftConfig {
                server: LEADER,
                range,
                index,
                old,
                new,
                ..
            } if old.iter().chain(new).any(|voter| *voter == HOLDER) => Some((*range, *index)),
            _ => None,
        });
        let naming: BTreeSet<(u64, u64)> = naming.collect();
        if naming.len() == 1 && naming.iter().all(|(range, _)| self.ranges == [*range]) {
            return Ok(());
        }
        Err(format!(
            "seed {}: the configurations on node 4 that name node 5, by range and index, are \
             {naming:?} and not one of {:?}",
            self.seed, self.ranges
        ))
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
                .any(|(one, two)| **from == server_addr(*one) && asks_for(payload.bytes(), *two))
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
