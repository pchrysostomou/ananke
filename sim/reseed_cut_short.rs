//! A re-seed that a crash cuts short, and the node's next start (SHARD.md §11, storage 8;
//! #99, D-212).
//!
//! A refused node builds a fresh engine beside the refused directory and writes a refused
//! mark into the store of one replica after the other. A crash between two of them leaves
//! stores that say nothing of the loss. Before D-212 the next start opened that directory,
//! because its marker did not say that it was lost. The replicas without a mark came back as
//! first starts, and they voted and led on state that the node had lost. No sweep reaches
//! this: the sharded sweep refuses a node on about half of its seeds and crashes none of them
//! inside the re-seed.
//!
//! **The shape.** Up to the refusal it is [`mod@crate::reseed`]'s run of the same seed, draw
//! for draw: three servers of six replicas, the victim down while the ranges compact past
//! it, its store marked lost, and a start that refuses it. From there on:
//!
//! - the victim crashes a chosen time after its refusal ([`Crash::after`]), while the
//!   re-seed runs, or shortly after it ended;
//! - on some runs an operator clears the refused directory away while the node is down
//!   ([`Crash::cleared`]), so the directory that the re-seed was building stands alone;
//! - the victim starts again, and all three servers run for [`TOGETHER`];
//! - server 1 crashes for good. A range that has to elect a leader now needs the victim's
//!   vote.
//!
//! **What it asserts** ([`CutShort::check`]). On every node: checks 1 to 4, the commit
//! majority, the range layer's folds, no replica back without its mark, and no vote after the
//! loss. On the correct node also what makes that so. If the crash came before the re-seed had
//! marked its directory whole, the next start refuses the node again and re-seeds it in the
//! generation after the newest one present. If it came later, the start opens that directory.
//! Either way all six replicas are back with their mark, in a directory that is marked whole.
//!
//! **Its pairs** are [`NodeVariant::OpenNewestEvenIfLost`], a start that does not ask, and
//! [`NodeVariant::UnfinishedReseedOpened`], the node before D-212. Both fail on the replicas
//! without a mark, and most of those runs hold a vote that such a replica gave.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::sim::{Sim, TraceRecord};
use ananke_env::{Environment, FileSystem, Instant, NodeId, RecoveredAs, TraceEvent};
use ananke_raft::core::Variants;
use ananke_raft::store::{Marker, mark_store_lost, marker_path};
use ananke_shard::identity::Variant;
use ananke_shard::variant::{NodeVariant, NodeVariants};
use ananke_shard::{UNFINISHED_RESEED, generation_dir, generation_of};

use crate::identity::{found, process, store};
use crate::ranges::{DIR, FIRST_RANGE, HOSTED, RANGES};
use crate::reseed::{
    BEFORE, DOWN, GONE, SERVERS, VICTIM, config, named_writer, server_config, spawn, writer,
};

/// How long the three servers run after the victim's start: longer than the re-seed and the
/// streams that fill its replicas take.
pub const TOGETHER: Duration = Duration::from_secs(4);
/// How long the victim and server 2 run without server 1.
pub const ALONE: Duration = Duration::from_secs(4);
/// The slice in which the run looks for the refusal, which is how finely the crash is aimed.
/// The refusal's record gives the crash its moment, so a slice only bounds the shortest one.
const SLICE: Duration = Duration::from_micros(20);
/// The longest the run waits for the refusal, or for the operator.
const BUDGET: Duration = Duration::from_secs(4);
/// The moments after the refusal at which [`Crash::of`] crashes the victim. The re-seed makes
/// the two system ranges' replicas and takes 34 to 53 ms over the first hundred seeds, so every
/// one of them falls inside it. It made all six before D-225, took 47 to 71 ms, and the moments
/// went up to 44 ms.
// D-225: 4, 14, 24, 34 and 44 before.
const MOMENTS: [Duration; 5] = [
    Duration::from_millis(4),
    Duration::from_millis(11),
    Duration::from_millis(18),
    Duration::from_millis(25),
    Duration::from_millis(32),
];

/// The crash of one run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Crash {
    /// How long after its refusal the victim crashes.
    pub after: Duration,
    /// Whether an operator clears the refused directory away before the next start. It does
    /// so only where the re-seed's own directory is there: without one the node would be
    /// left with an empty disk under its old id, which no rule makes safe (D-212, #43).
    pub cleared: bool,
}

impl Crash {
    /// The crash of a sweep's run `run`: one of the five moments after the other, and every
    /// other five runs with the refused directory cleared away.
    #[must_use]
    pub fn of(run: u64) -> Self {
        let moments = u64::try_from(MOMENTS.len()).expect("small");
        Self {
            after: MOMENTS[usize::try_from(run % moments).expect("small")],
            cleared: (run / moments) % 2 == 1,
        }
    }
}

/// One run.
#[derive(Clone, Debug)]
pub struct CutShort {
    /// The seed.
    pub seed: u64,
    /// The node's variants.
    pub node_variants: NodeVariants,
    /// The crash that was asked for.
    pub crash: Crash,
    /// Whether the operator found the re-seed's directory and cleared the refused one.
    pub cleared: bool,
    /// Whether the directory that the re-seed was building was marked whole on the victim's
    /// disk when the crash had taken what it takes.
    pub whole: bool,
    /// Whether that directory had a file in it by then.
    // D-306
    pub begun: bool,
    /// What the marker of that directory said then, if the crash fell into the writing of it:
    /// there, and neither whole nor lost ([`Marker::of`]). The re-seed did not finish then
    /// either, and the start that finds the directory alone names the marker and not
    /// [`UNFINISHED_RESEED`].
    // D-225
    pub torn: Option<String>,
    /// Why the start after the crash refused the node again, if it did.
    pub refused_again: Option<String>,
    /// How each replica of the victim was restated after that start, the first time.
    pub restated: BTreeMap<u64, RecoveredAs>,
    /// The ranges whose replica on the victim came back empty and was given nothing, no entry
    /// and no snapshot, in [`TOGETHER`].
    pub starved: BTreeSet<u64>,
    /// The votes that the victim's replicas without a mark granted, by range.
    pub votes: BTreeMap<u64, usize>,
    /// The ranges that got a leader by such a vote after server 1 was gone.
    pub elected: BTreeSet<u64>,
    /// Whether the victim's newest directory was marked whole when the run ended.
    pub whole_at_the_end: bool,
    /// The run.
    pub records: Vec<TraceRecord>,
}

impl CutShort {
    /// The ranges whose replica came back without its mark.
    #[must_use]
    pub fn unmarked(&self) -> BTreeSet<u64> {
        self.restated
            .iter()
            .filter(|(_, state)| **state == RecoveredAs::Neither)
            .map(|(&range, _)| range)
            .collect()
    }

    /// Why the look of a start ended the victim's process, the last time that it did.
    // D-306
    #[must_use]
    pub fn ended(&self) -> Option<&str> {
        self.records.iter().rev().find_map(|r| match &r.event {
            TraceEvent::NodeIs {
                node: VICTIM,
                found,
                does: "ends",
                ..
            } => Some(found.as_str()),
            _ => None,
        })
    }

    /// The run's verdict (the module's head).
    ///
    /// # Errors
    ///
    /// The first violation, with the seed and the crash.
    pub fn check(&self) -> Result<(), String> {
        let seed = self.seed;
        let fail = |what: String| {
            Err(format!(
                "seed {seed}: crashed {:?} after the refusal{}: {what}",
                self.crash.after,
                if self.cleared {
                    ", the refused directory cleared away"
                } else {
                    ""
                }
            ))
        };
        crate::raft_checks(&self.records, SERVERS, Variants::default()).or_else(fail)?;
        ananke_shard::invariants::all(&self.records).or_else(fail)?;
        let as_before = self
            .node_variants
            .contains(NodeVariant::UnfinishedReseedOpened)
            || self
                .node_variants
                .contains(NodeVariant::OpenNewestEvenIfLost);
        if !as_before {
            match &self.refused_again {
                None if !self.whole => {
                    return fail(
                        "the re-seed had not marked its directory whole, and the next start \
                         opened a directory all the same"
                            .to_owned(),
                    );
                }
                Some(reason) if self.whole => {
                    return fail(format!(
                        "the re-seed had marked its directory whole, and the next start \
                         refused the node again: {reason}"
                    ));
                }
                // One reason for each of the two ways in which a re-seed can be cut short.
                Some(reason)
                    if self.cleared
                        && match &self.torn {
                            None => reason != UNFINISHED_RESEED,
                            Some(marker) => !reason.ends_with(marker.as_str()),
                        } =>
                {
                    return fail(format!(
                        "the unfinished directory stood alone, and the next start refused \
                         the node for another reason: {reason}"
                    ));
                }
                _ => {}
            }
        }
        let unmarked = self.unmarked();
        if !unmarked.is_empty() {
            return fail(format!(
                "the victim's replicas of {unmarked:?} came back without a refused mark, \
                 after the node had lost its store"
            ));
        }
        if self.restated.len() != usize::try_from(HOSTED).expect("small") {
            return fail(format!(
                "only the victim's replicas of {:?} came back, of the {HOSTED} it hosts",
                self.restated.keys()
            ));
        }
        if !as_before && !self.whole_at_the_end {
            return fail("the victim's newest directory is not marked whole".to_owned());
        }
        if !self.starved.is_empty() {
            return fail(format!(
                "the victim's replicas of {:?} came back empty and were given nothing in \
                 {TOGETHER:?}",
                self.starved
            ));
        }
        // Last, so a run that breaks another check names that one.
        ananke_raft::invariants::no_vote_after_a_loss(crate::traced(&self.records)).or_else(fail)
    }
}

/// How long the nodes of [`run_as`] have to make their disks.
// D-306
const FOUNDED: Duration = Duration::from_secs(2);

/// Runs `seed` with the victim crashed as `crash` says.
#[must_use]
pub fn run(seed: u64, crash: Crash, node_variants: NodeVariants) -> CutShort {
    run_as(seed, crash, node_variants, None)
}

/// [`run`], where `identity` says by which rules the nodes know who they are (ananke#43). Their disks
/// are made before the first of them starts, and each start looks at its own.
// D-306
#[must_use]
pub fn run_as(
    seed: u64,
    crash: Crash,
    node_variants: NodeVariants,
    identity: Option<Variant>,
) -> CutShort {
    let variants = Variants::default();
    let mut sim = Sim::with_panic_decoder(config(seed), &ananke_shard::frame::studio);
    let nodes: Vec<NodeId> = (0..SERVERS as usize).map(|_| sim.add_node()).collect();
    let client = sim.add_node();
    let committed: Arc<Mutex<u64>> = Arc::default();
    let spawn = |sim: &Sim, at: NodeId, id: u64, loses: bool| {
        let Some(rules) = identity else {
            return spawn(sim, at, id, variants, node_variants, loses);
        };
        let (env, config) = (sim.env(at), server_config(id, variants, node_variants));
        env.clone().spawn("node", async move {
            let lost = "the scenario lost this node's store";
            if loses && mark_store_lost(&env, Path::new(DIR), lost).await.is_err() {
                return;
            }
            process(env, config, rules).await;
        });
    };
    if identity.is_some() {
        for id in 1..=SERVERS {
            let env = sim.env(nodes[id as usize - 1]);
            let config = server_config(id, variants, node_variants);
            env.clone().spawn("found", async move {
                found(env, &config).await.expect("the disk takes it");
            });
        }
        sim.run_for(FOUNDED);
    }
    let marked = Marker::Whole(identity.map(|_| store(VICTIM)));
    for id in 1..=SERVERS {
        spawn(&sim, nodes[id as usize - 1], id, false);
    }
    for i in 0..RANGES {
        let env = sim.env(client);
        let inner = env.clone();
        let committed = committed.clone();
        if identity.is_some() {
            let writes = named_writer(inner, i + 1, FIRST_RANGE + i, committed);
            env.spawn("client", writes);
        } else {
            env.spawn("client", writer(inner, i + 1, FIRST_RANGE + i, committed));
        }
    }
    sim.run_for(BEFORE);
    let at = nodes[VICTIM as usize - 1];
    sim.crash(at);
    sim.run_for(GONE);
    sim.restart(at);
    spawn(&sim, at, VICTIM, true);
    let refused = refusal(&mut sim);
    sim.run_until((refused + crash.after).max(sim.now()));
    sim.crash(at);
    let marker = marker_on_disk(&sim, at, 1);
    let whole = marker == marked;
    let first_reseed = generation_dir(Path::new(DIR), 1);
    let begun = !sim.durable_names(at, &first_reseed).is_empty();
    let torn = match marker {
        Marker::Lost(why) => Some(why),
        Marker::Whole(_) | Marker::Absent | Marker::Later(_) => None,
    };
    sim.run_for(DOWN);
    sim.restart(at);
    let start = sim.trace_len();
    let cleared = crash.cleared && clear(&mut sim, at);
    spawn(&sim, at, VICTIM, false);
    sim.run_for(TOGETHER);
    let alone = sim.trace_len();
    sim.crash(nodes[0]);
    sim.run_for(ALONE);

    let records = sim.trace();
    let refused_again = records[start..].iter().find_map(|r| match &r.event {
        TraceEvent::RaftRefused { server, reason } if *server == VICTIM => Some(reason.clone()),
        _ => None,
    });
    // A crash before the re-seed made its directory leaves generation 1 to the next start.
    let newest = [2, 1].into_iter().find(|&generation| {
        let dir = generation_dir(Path::new(DIR), generation);
        !sim.durable_names(at, &dir).is_empty()
    });
    let (restated, starved) = came_back(&records[start..alone]);
    let (votes, elected) = voted_without_a_mark(&records[start..], alone - start, &restated);
    CutShort {
        seed,
        node_variants,
        crash,
        cleared,
        whole,
        begun,
        torn,
        refused_again,
        restated,
        starved,
        votes,
        elected,
        whole_at_the_end: newest.is_some_and(|newest| marker_on_disk(&sim, at, newest) == marked),
        records,
    }
}

/// Runs until the victim is refused, and gives the moment.
fn refusal(sim: &mut Sim) -> Instant {
    let mut scanned = sim.trace_len();
    let mut waited = Duration::ZERO;
    while waited < BUDGET {
        sim.run_for(SLICE);
        waited += SLICE;
        let records = sim.trace_from(scanned);
        scanned += records.len();
        for record in &records {
            if matches!(record.event, TraceEvent::RaftRefused { server, .. } if server == VICTIM) {
                return record.at;
            }
        }
    }
    panic!("the victim, whose store is marked lost, is refused");
}

/// What the marker of the node's directory of `generation` says on its disk, as the disk is
/// durably at this moment.
fn marker_on_disk(sim: &Sim, at: NodeId, generation: u64) -> Marker {
    let marker = marker_path(&generation_dir(Path::new(DIR), generation));
    Marker::of(sim.durable_contents(at, &marker).as_deref())
}

/// How each of the victim's replicas was restated in `records`, the first time, and which of
/// them came back empty and were given nothing there.
fn came_back(records: &[TraceRecord]) -> (BTreeMap<u64, RecoveredAs>, BTreeSet<u64>) {
    let mut restated = BTreeMap::new();
    let mut fed = BTreeSet::new();
    for record in records {
        match record.event {
            TraceEvent::RaftRecovered {
                server,
                range,
                last_index,
                state,
                ..
            } if server == VICTIM => {
                restated.entry(range).or_insert(state);
                if last_index > 0 {
                    fed.insert(range);
                }
            }
            // What a start states of the log it holds comes before its `RaftRecovered`, so an
            // append or a snapshot after that one is new.
            TraceEvent::RaftAppend { server, range, .. }
            | TraceEvent::RaftSnapshot { server, range, .. }
                if server == VICTIM && restated.contains_key(&range) =>
            {
                fed.insert(range);
            }
            _ => {}
        }
    }
    let starved = restated
        .keys()
        .copied()
        .filter(|range| !fed.contains(range))
        .collect();
    (restated, starved)
}

/// The votes that the victim's replicas without a mark granted in `records`, by range, and
/// the ranges that one of those votes gave a leader from the record `alone` on.
fn voted_without_a_mark(
    records: &[TraceRecord],
    alone: usize,
    restated: &BTreeMap<u64, RecoveredAs>,
) -> (BTreeMap<u64, usize>, BTreeSet<u64>) {
    let mut votes = BTreeMap::new();
    let mut granted: BTreeSet<(u64, u64, u64)> = BTreeSet::new();
    let mut elected = BTreeSet::new();
    for (index, record) in records.iter().enumerate() {
        match record.event {
            TraceEvent::RaftVote {
                server,
                range,
                term,
                candidate,
                granted: true,
                pre: false,
            } if server == VICTIM && restated.get(&range) == Some(&RecoveredAs::Neither) => {
                *votes.entry(range).or_insert(0) += 1;
                granted.insert((range, term, candidate));
            }
            TraceEvent::RaftLeader {
                server,
                range,
                term,
                ..
            } if index >= alone && granted.contains(&(range, term, server)) => {
                elected.insert(range);
            }
            _ => {}
        }
    }
    (votes, elected)
}

/// The operator: removes every file of the node's configured directory, the refused one, if a
/// re-seed's directory stands beside it. Whether it did.
fn clear(sim: &mut Sim, at: NodeId) -> bool {
    let removed: Arc<Mutex<Option<usize>>> = Arc::default();
    let out = removed.clone();
    let env = sim.env(at);
    let inner = env.clone();
    env.spawn("operator", async move {
        let base = PathBuf::from(DIR);
        let parent = base.parent().expect("the directory has a parent");
        let beside = inner.fs().read_dir(parent).await.unwrap_or_default();
        let reseeds = beside
            .iter()
            .filter_map(|name| name.file_name())
            .filter_map(|name| generation_of(&base, &name.to_string_lossy()))
            .any(|generation| generation > 0);
        let mut files = 0;
        let mut dirs = if reseeds { vec![base] } else { Vec::new() };
        while let Some(dir) = dirs.pop() {
            let Ok(names) = inner.fs().read_dir(&dir).await else {
                continue;
            };
            for name in names {
                let path = dir.join(name);
                if inner.fs().remove_file(&path).await.is_ok() {
                    files += 1;
                } else {
                    dirs.push(path);
                }
            }
            let _ = inner.fs().sync_dir(&dir).await;
        }
        *out.lock().expect("the count") = Some(files);
    });
    let mut waited = Duration::ZERO;
    let step = Duration::from_millis(1);
    while waited < BUDGET && removed.lock().expect("the count").is_none() {
        sim.run_for(step);
        waited += step;
    }
    let files = *removed.lock().expect("the count");
    files.expect("the operator is done within the budget") > 0
}
