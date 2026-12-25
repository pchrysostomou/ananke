//! Temporary, never merged: the directed cases of #248 and #372, and what a way out could open.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{Environment, RangeCause, StartOver, TraceEvent};
use ananke_raft::apply::{Command, user_key, user_key_of};
use ananke_raft::invariants::no_vote_after_a_loss;
use ananke_shard::invariants;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::reseed::generation_dir;
use ananke_storage::{Engine, EngineConfig};
use bytes::Bytes;

use super::placeholder::{Run, on, sound};
use super::{FIRST_RANGE, NODES};
use crate::raft::{self, server_addr};

const P: u64 = FIRST_RANGE;
const JOINER: u64 = NODES + 1;
const ALL: [u64; 3] = [1, 2, 3];
const KEYS: [&str; 4] = ["k1", "k10", "k11", "k12"];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Case {
    /// #248, 1: the split finds its right half.
    Splits,
    /// #248, 2: P's log holds old values of the right half's keys.
    Values,
    /// #248, 3: P's log is replayed below the split, and a snapshot brings the rest.
    Outside,
    /// #372: an earlier split in P's log gives P a descriptor over the right half.
    Described,
    /// #372, its worse half: the node stops there, and P comes by a snapshot.
    Worse,
    /// P's leader compacted before the split, and the right half is on the node first.
    Early,
    /// The node starts twice more before any stream, and P's leader is gone.
    Later,
    /// A second store is lost before the first is back.
    Two,
    /// A second store is lost once the first is back.
    TwoAfter,
    /// P has left the node while it was down, and the right half has not.
    Apart,
}

pub const CASES: [Case; 10] = [
    Case::Splits,
    Case::Values,
    Case::Outside,
    Case::Described,
    Case::Worse,
    Case::Early,
    Case::Later,
    Case::Two,
    Case::TwoAfter,
    Case::Apart,
];

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

struct World {
    seed: u64,
    run: Run,
    first: u64,
    second: u64,
    node: u64,
    note: String,
    held: &'static str,
}

impl World {
    fn new(seed: u64, last: u64, threshold: Option<u64>) -> Result<Self, String> {
        let run = Run::of(seed, last, |config| {
            config.range_variants = RangeVariants::correct();
            if let Some(threshold) = threshold {
                config.raft.snapshot_threshold = threshold;
            }
        })?;
        let first = raft::leader_of_range(&run.cluster.sim, P);
        let second = first % NODES + 1;
        let node = (1..=NODES).sum::<u64>() - first - second;
        Ok(Self {
            seed,
            run,
            first,
            second,
            node,
            note: String::new(),
            held: "",
        })
    }

    fn set(&mut self, range: u64, keys: &[&'static str], value: &'static str) -> Result<(), String> {
        for key in keys {
            let (key, value) = (Bytes::from(*key), Bytes::from(value));
            self.run.done(range, Command::Put { key, value })?;
        }
        Ok(())
    }

    fn cut(&mut self, others: &[u64]) {
        let lost = self.run.node(self.node);
        let others: Vec<_> = others.iter().map(|id| self.run.node(*id)).collect();
        self.run.sim().partition(&[lost], &others);
    }

    /// The first record from `from` on that `seen` takes, within `span` of now.
    fn within(
        &mut self,
        from: usize,
        span: Duration,
        seen: impl Fn(&TraceRecord) -> bool,
    ) -> Option<usize> {
        let deadline = self.run.sim().now() + span;
        let mut read = from;
        loop {
            let records = self.run.sim().trace_from(read);
            if let Some(at) = records.iter().position(&seen) {
                return Some(read + at);
            }
            read += records.len();
            if self.run.sim().now() >= deadline {
                return None;
            }
            self.run.sim().run_for(ms(2));
        }
    }

    /// When `node`'s replica of `range` stands at `index` or past it, in microseconds from now.
    fn reaches(&mut self, node: u64, from: usize, range: u64, index: u64) -> Option<u128> {
        let now = self.run.sim().now();
        let at = self.within(from, Duration::from_secs(15), |record| {
            on(record, node)
                && match record.event {
                    TraceEvent::RaftApply {
                        range: of,
                        index: to,
                        ..
                    }
                    | TraceEvent::RaftSnapshot {
                        range: of,
                        last_index: to,
                        taken: false,
                        ..
                    } => of == range && to >= index,
                    _ => false,
                }
        })?;
        let record = self.run.sim().trace_from(at)[0].clone();
        Some(if record.at > now {
            record.at.duration_since(now).as_micros()
        } else {
            0
        })
    }

    fn committed(&mut self, range: u64) -> u64 {
        self.run
            .sim()
            .trace()
            .iter()
            .filter_map(|record| match record.event {
                TraceEvent::RaftCommit {
                    range: of, index, ..
                } if of == range => Some(index),
                _ => None,
            })
            .max()
            .unwrap_or(0)
    }

    /// The node starts on a lost store, cut off from P's leader, until `right` runs there.
    fn right_half_first(&mut self, right: u64) -> Result<usize, String> {
        let node = self.node;
        self.run.crash(node);
        self.cut(&[self.first]);
        let from = self.run.restart(node, true, |_| {});
        let made = self.within(from, ms(1500), |record| {
            on(record, node)
                && matches!(record.event, TraceEvent::RangeCreated {
                    range: of, cause: RangeCause::Snapshot, ..
                } if of == right)
        });
        let Some(made) = made else {
            self.held = "the right half was held back; ";
            return Ok(from);
        };
        self.run.until(made, "the right half did not start", |record| {
            on(record, node)
                && matches!(record.event, TraceEvent::RaftRecovered { range: of, .. } if of == right)
        })?;
        Ok(from)
    }

    fn installs(&mut self, from: usize, range: u64) -> usize {
        let node = self.node;
        self.run
            .sim()
            .trace_from(from)
            .iter()
            .filter(|record| {
                on(record, node)
                    && matches!(record.event, TraceEvent::RaftSnapshot {
                        range: of, taken: false, ..
                    } if of == range)
            })
            .count()
    }

    /// The end: what fails, and what the node's disk holds beside what it should.
    fn judge(mut self, losses: u64, want: &BTreeMap<&str, &str>) -> Result<String, String> {
        self.run.sim().run_for(ms(700));
        let records = self.run.sim().trace();
        let folds = invariants::folded_for_moves(&records);
        let failing: BTreeSet<String> = folds
            .verdicts()
            .into_iter()
            .filter_map(|(fold, verdict)| verdict.err().map(|_| format!("{fold:?}")))
            .collect();
        let sound = sound(self.seed, &records, 0).err().map(|why| {
            why.replace("\\0", "").chars().take(150).collect::<String>()
        });
        let votes = no_vote_after_a_loss(crate::traced(&records)).err();
        let refused = records
            .iter()
            .filter(|record| {
                matches!(record.event, TraceEvent::RaftSnapshotStartOver {
                    reason: StartOver::Overlaps, ..
                })
            })
            .count();
        let at = usize::try_from(self.node - 1).expect("small");
        let store = generation_dir(&self.run.cluster.nodes[at].1.engine.dir, losses);
        let node = self.run.node(self.node);
        self.run.crash(self.node);
        self.run.sim().restart(node);
        let out: Arc<Mutex<Option<BTreeMap<String, String>>>> = Arc::default();
        let env = self.run.sim().env(node);
        env.clone().spawn("pairs", {
            let out = out.clone();
            async move {
                let Ok((engine, _)) = Engine::open(env, EngineConfig::new(store)).await else {
                    return;
                };
                let version = engine.snapshot();
                let (from, to) = (user_key(b"k1"), user_key(b"k2"));
                if let Ok(found) = engine.scan(&from[..]..&to[..], &version).await {
                    let text = |bytes: &[u8]| String::from_utf8_lossy(bytes).into_owned();
                    *out.lock().expect("the read") = Some(
                        found
                            .into_iter()
                            .map(|(key, value)| {
                                (text(user_key_of(&key).unwrap_or(&key)), text(&value))
                            })
                            .collect(),
                    );
                }
            }
        });
        for _ in 0..400 {
            if out.lock().expect("the read").is_some() {
                break;
            }
            self.run.sim().run_for(ms(5));
        }
        let Some(disk) = out.lock().expect("the read").take() else {
            return self.run.not_built("the node's disk was not read");
        };
        let missing: Vec<_> = want.keys().filter(|key| !disk.contains_key(**key)).collect();
        let stale: Vec<_> = want
            .iter()
            .filter(|(key, value)| disk.get(**key).is_some_and(|is| !is.contains(**value)))
            .map(|(key, _)| key)
            .collect();
        let extra: Vec<_> = disk
            .keys()
            .filter(|key| !want.contains_key(key.as_str()))
            .collect();
        let bad = !(failing.is_empty()
            && sound.is_none()
            && votes.is_none()
            && missing.is_empty()
            && stale.is_empty()
            && extra.is_empty());
        Ok(format!(
            "{} beside {} overlaps {refused} fails {failing:?} missing {missing:?} stale {stale:?} \
             extra {extra:?} votes {} sound {sound:?} {}{}",
            if bad { "BAD" } else { "GOOD" },
            folds.owners().splits_beside_their_right_half(),
            if votes.is_some() { "BROKEN" } else { "ok" },
            self.held,
            self.note
        ))
    }
}

pub fn way(seed: u64, case: Case) -> Result<String, String> {
    let new: BTreeMap<&str, &str> = KEYS.iter().map(|key| (*key, "new")).collect();
    match case {
        Case::Splits | Case::Values | Case::Early => {
            let threshold = (case == Case::Early).then_some(60);
            let mut world = World::new(seed, NODES, threshold)?;
            if case != Case::Splits {
                world.set(P, &KEYS, "old")?;
            }
            if case == Case::Early {
                world.set(P, &["k0"; 90], "old")?;
            }
            let (right, _) = world.run.split(P, "k1", ALL)?;
            world.run.lead(right, world.second, ALL)?;
            world.run.lead(P, world.first, ALL)?;
            world.set(right, &KEYS, "new")?;
            let from = world.right_half_first(right)?;
            let index = world.committed(P);
            world.run.sim().heal();
            let took = world.reaches(world.node, from, P, index);
            world.note = format!("back {took:?} installs {}", world.installs(from, P));
            world.judge(1, &new)
        }
        Case::Described | Case::Worse => {
            let stop = case == Case::Worse;
            let mut world = World::new(seed, NODES, stop.then_some(60))?;
            let (_, s1) = world.run.split(P, "k15", ALL)?;
            world.set(P, &["k0"; 8], "old")?;
            let (inner, _) = world.run.split(P, "k1", ALL)?;
            world.run.lead(inner, world.second, ALL)?;
            world.run.lead(P, world.first, ALL)?;
            world.set(inner, &KEYS, "new")?;
            let from = world.right_half_first(inner)?;
            world.run.sim().heal();
            let node = world.node;
            if stop {
                // Right after the earlier split, or once P has come by a stream instead.
                let deadline = world.run.sim().now() + Duration::from_secs(8);
                let mut read = from;
                loop {
                    let records = world.run.sim().trace_from(read);
                    if records.iter().any(|record| {
                        on(record, node)
                            && match record.event {
                                TraceEvent::RangeDescriptor { range, index, .. } => {
                                    range == P && index >= s1
                                }
                                TraceEvent::RaftSnapshot { range, taken, .. } => {
                                    range == P && !taken
                                }
                                _ => false,
                            }
                    }) {
                        break;
                    }
                    read += records.len();
                    if world.run.sim().now() >= deadline {
                        return world.run.not_built("nothing of P came");
                    }
                    world.run.sim().run_for(Duration::from_micros(50));
                }
                world.run.crash(node);
                world.set(P, &["k0"; 90], "old")?;
                world.run.restart(node, false, |_| {});
            }
            let index = world.committed(P);
            let took = world.reaches(node, from, P, index);
            world.note = format!("back {took:?} installs {}", world.installs(from, P));
            // The first split's right half begins at k15 and holds no key.
            world.judge(1, &new)
        }
        Case::Outside => {
            let mut world = World::new(seed, JOINER, Some(60))?;
            world.set(P, &KEYS, "old")?;
            world.run.lead(P, world.first, ALL)?;
            let node = world.node;
            world.run.crash(node);
            let from = world.run.restart(node, true, |_| {});
            let index = world.committed(P);
            if world.reaches(node, from, P, index).is_none() {
                return world.run.not_built("P did not come before the split");
            }
            world.run.crash(node);
            let (first, second) = (world.first, world.second);
            let (right, s) = world.run.split(P, "k1", [first, second, first])?;
            world.run.change(right, [first, second, JOINER])?;
            world.set(P, &["k0"; 90], "old")?;
            world.run.restart(node, false, |_| {});
            let took = world.reaches(node, from, P, s + 1);
            world.note = format!("back {took:?} installs {}", world.installs(from, P));
            world.judge(1, &BTreeMap::new())
        }
        Case::Later => {
            let mut world = World::new(seed, NODES, None)?;
            world.set(P, &KEYS, "new")?;
            world.run.lead(P, world.first, ALL)?;
            let node = world.node;
            world.run.crash(node);
            world.cut(&[world.first, world.second]);
            let from = world.run.restart(node, true, |_| {});
            world.run.sim().run_for(ms(400));
            for _ in 0..2 {
                world.run.crash(node);
                world.run.restart(node, false, |_| {});
                world.run.sim().run_for(ms(200));
            }
            let index = world.committed(P);
            // P's leader goes, and the one good voter left asks the node for its vote.
            world.run.crash(world.first);
            world.run.sim().heal();
            world.run.sim().run_for(Duration::from_secs(3));
            let at = world.run.sim().trace_len();
            world.run.restart(world.first, false, |_| {});
            let took = world.reaches(node, from, P, index);
            let _ = at;
            world.note = format!("back {took:?} installs {}", world.installs(from, P));
            world.judge(1, &new)
        }
        Case::Two | Case::TwoAfter => {
            let mut world = World::new(seed, NODES, None)?;
            let (right, _) = world.run.split(P, "k1", ALL)?;
            world.set(right, &KEYS, "new")?;
            world.run.lead(right, world.first, ALL)?;
            world.run.lead(P, world.first, ALL)?;
            let (node, second) = (world.node, world.second);
            let index = world.committed(right);
            world.run.crash(node);
            let from = world.run.restart(node, true, |_| {});
            if case == Case::TwoAfter && world.reaches(node, from, right, index).is_none() {
                return world.run.not_built("the first did not come back");
            }
            world.run.crash(second);
            let then = world.run.restart(second, true, |_| {});
            let one = world.reaches(node, from, right, index);
            let two = world.reaches(second, then, right, index);
            let writes = world.set(right, &["k1"], "new").is_ok();
            let after = world.run.sim().trace_from(then);
            let lost = after.iter().filter(|r| matches!(r.event, TraceEvent::RaftQuorumLost { range, .. } if range == right)).count();
            let led = after.iter().filter(|r| matches!(r.event, TraceEvent::RaftLeader { range, .. } if range == right)).count();
            let sent = after.iter().filter(|r| matches!(r.event, TraceEvent::RaftSnapshot { range, taken: true, .. } if range == right)).count();
            let down = after.iter().filter(|r| on(r, world.first) && matches!(&r.event, TraceEvent::RaftTerm { range, role, .. } if *range == right && *role != "leader")).count();
            world.note = format!("back {one:?} second back {two:?} writes {writes}; QL {lost} LED {led} TAKEN {sent} DOWN {down}");
            world.judge(1, &new)
        }
        Case::Apart => {
            let mut world = World::new(seed, JOINER, None)?;
            let (right, _) = world.run.split(P, "k1", ALL)?;
            world.run.lead(right, world.second, ALL)?;
            world.set(right, &KEYS, "new")?;
            world.run.lead(P, world.first, ALL)?;
            let node = world.node;
            world.run.crash(node);
            world.run.change(P, [world.first, world.second, JOINER])?;
            let index = world.committed(right);
            let from = world.run.restart(node, true, |_| {});
            let took = world.reaches(node, from, right, index);
            world.run.sim().run_for(Duration::from_secs(20));
            let gone = world
                .run
                .sim()
                .trace_from(from)
                .iter()
                .find(|record| {
                    on(record, node)
                        && matches!(record.event, TraceEvent::RangeRemoved { range, .. } if range == P)
                })
                .map(|record| record.at);
            let started = world.run.sim().trace_from(from)[0].at;
            let gone = gone.map(|at| at.duration_since(started).as_millis());
            let (_, answer) =
                world
                    .run
                    .cluster
                    .send_at(P, Command::ProbeReplica, server_addr(node));
            world.run.sim().run_for(ms(200));
            let probe = answer.lock().expect("the answer").take();
            let probe: String = format!("{probe:?}").chars().take(60).collect();
            world.note =
                format!("right half back {took:?} P collected after {gone:?} ms, probe {probe}");
            world.judge(1, &new)
        }
    }
}
