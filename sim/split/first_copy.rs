//! **The first copy of a right half** (SHARD.md §5, "A right half keeps its majority"; #406). P
//! is on nodes 1 to 3 and splits at the entry `s`. R, the right half, gets the same three voters,
//! and each of them makes its replica when its own P applies `s`. A voter that is given P from
//! after `s` before it has applied `s` gets no R, and loses the keys of R that it had in P.
//!
//! **The run by a snapshot** ([`run_by_a_snapshot`]). P's leader is `first`, and a draw of the
//! seed says which of the other two is `second` and which is `behind`. All three have every write
//! of R's keys when it begins. What goes wrong is the network's: links that are cut, and links
//! that lose every frame longer than [`LEFT_FRAME`], so that R's snapshot reaches nobody while
//! P's left half does.
//!
//! 1. `behind` is cut off, and P is asked for the split. At the step at which `second` has `s` in
//!    its log the link to it is cut. Its answer still arrives, so `s` is committed and `second`
//!    does not hear of it.
//! 2. `first` applies `s`, has R, and cuts its log of P at `s`. `behind` comes back. It has no
//!    `s`, so `first` streams P to it from after the split.
//! 3. P goes on with these two, and `first` cuts its log past the last entry that `second` has.
//!    `second` comes back, and it is streamed P from after `s` too.
//! 4. At the step at which `second` has installed that, `first` crashes and loses its store. The
//!    network is whole from then on.
//!
//! Where nobody names the open split (`OpenSplitsUnnamed`), `second` drops the `s` of its log and
//! R was on `first` alone. With the rule `second` applies `s` before the install, and has R.
// D-NNN

use std::collections::BTreeSet;
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{Environment, NodeId, TraceEvent};
use ananke_raft::apply::{Command, Outcome};
use ananke_raft::client::Reply;
use ananke_raft::store::mark_store_lost;
use ananke_shard::range_variant::RangeVariants;
use bytes::Bytes;

use super::crash::{OPERATOR, SETTLE};
use super::restated::step_until;
use super::{BOOTSTRAP, LEFT_KEY, PARENT, SPLIT_KEY, Shape, checked, config, server_config_of};
use crate::raft::{leader_of_range, server_addr};
use crate::ranges::fixture::{Cluster, start};

/// The longest frame that a limited link carries: longer than a frame of P's left half, whose
/// values are a byte each, and shorter than a chunk of R's snapshot.
pub const LEFT_FRAME: usize = 4 * 1024;
/// The keys of R that are written before the split.
pub const RIGHT_KEYS: [&str; 4] = ["k1", "k1-1", "k1-2", "k1-3"];
/// How long each of their values is.
const RIGHT_BYTES: usize = 4 * 1024;
/// The writes of P's left half that follow the split's entry: more than the snapshot threshold,
/// so that P's leader cuts its log at the split, and past it once these are committed.
const WRITES_AFTER: u8 = 20;
/// How long the run goes on after the loss, before R's keys are read.
pub const AFTER_THE_LOSS: Duration = Duration::from_secs(8);
/// How long R may be without a leader after the loss: the most over 100 seeds is 260 ms.
pub const LED_WITHIN: Duration = Duration::from_millis(500);
/// How long a node has for the answer to a read.
const READ_WAIT: Duration = Duration::from_millis(300);

/// One run in which the node that applied a split first loses its store.
#[derive(Clone)]
pub struct FirstCopyLost {
    /// The seed.
    pub seed: u64,
    /// P's leader, the first to apply the split and the one that loses its store.
    pub first: u64,
    /// The node that has the split in its log and has not heard that it is committed.
    pub second: u64,
    /// The node that never had the split's entry.
    pub behind: u64,
    /// The split's index in P's log.
    pub split: u64,
    /// The right half's id.
    pub right: u64,
    /// The place of the first record after the loss.
    pub loss: usize,
    /// What a read of each of [`RIGHT_KEYS`] was answered by some node at the end, if by any.
    pub read: Vec<Option<Bytes>>,
    /// The records, from the first start to the end.
    pub records: Vec<TraceRecord>,
}

/// The value that the key at `place` of [`RIGHT_KEYS`] had before the split.
fn written(place: usize) -> Bytes {
    Bytes::from(vec![
        u8::try_from(place + 1).expect("few keys");
        RIGHT_BYTES
    ])
}

impl FirstCopyLost {
    /// Every check of the run: that no node stopped, Raft's checks and the range layer's.
    ///
    /// # Errors
    ///
    /// The first violation, with the seed.
    pub fn check(&self) -> Result<(), String> {
        checked(self.seed, &self.records)
    }

    /// The nodes that had made a replica of R by the loss.
    #[must_use]
    pub fn holders(&self) -> BTreeSet<u64> {
        let made = self.records[..self.loss].iter().filter(|record| {
            matches!(record.event, TraceEvent::RangeCreated { range, .. } if range == self.right)
        });
        made.filter_map(|record| record.node.map(|node| u64::from(node.get())))
            .collect()
    }

    /// Whether R had committed an entry of its own by the loss.
    #[must_use]
    pub fn committed(&self) -> bool {
        self.records[..self.loss].iter().any(|record| {
            matches!(record.event, TraceEvent::RaftCommit { range, index, .. }
                if range == self.right && index > self.split)
        })
    }

    /// Whether `second` committed the split's entry before the loss.
    #[must_use]
    pub fn second_committed(&self) -> bool {
        self.records[..self.loss].iter().any(|record| {
            matches!(record.event, TraceEvent::RaftCommit { server, range, index, .. }
                if (server, range) == (self.second, PARENT) && index >= self.split)
        })
    }

    /// How long after the loss a node first led R, and which.
    #[must_use]
    pub fn led(&self) -> Option<(u64, Duration)> {
        let after = &self.records[self.loss..];
        let from = after.first()?.at;
        after.iter().find_map(|record| match record.event {
            TraceEvent::RaftLeader { server, range, .. } if range == self.right => {
                Some((server, record.at.duration_since(from)))
            }
            _ => None,
        })
    }

    /// How many of [`RIGHT_KEYS`] were read back with the value that had been acknowledged.
    #[must_use]
    pub fn read_back(&self) -> usize {
        let read = self.read.iter().enumerate();
        read.filter(|(place, value)| value.as_ref() == Some(&written(*place)))
            .count()
    }
}

/// Cuts the links between the servers `a` and `b`, both ways.
fn apart(cluster: &mut Cluster, a: u64, b: u64) {
    let [a, b] = [a, b].map(|id| cluster.node(id).0);
    cluster.sim.block(a, b);
    cluster.sim.block(b, a);
}

fn put(key: &str, value: Bytes) -> Command {
    Command::Put {
        key: Bytes::copy_from_slice(key.as_bytes()),
        value,
    }
}

/// Runs the server `id` until its P is a snapshot's that reaches to `past` at least.
fn until_fed(cluster: &mut Cluster, seen: &mut usize, id: u64, past: u64) {
    let what = format!("node {id} was not given P from after {past}");
    step_until(&mut cluster.sim, seen, &what, |record| {
        matches!(record.event, TraceEvent::RaftSnapshot { server, range, last_index, .. }
            if (server, range) == (id, PARENT) && last_index >= past)
    });
}

/// Runs until the server `id` has cut its log of P at `past` or later: where.
fn until_cut(cluster: &mut Cluster, seen: &mut usize, id: u64, past: u64) -> u64 {
    let what = format!("node {id} did not cut its log of P at {past}");
    let cut = step_until(&mut cluster.sim, seen, &what, |record| {
        matches!(record.event, TraceEvent::RaftCompacted { server, range, through }
            if (server, range) == (id, PARENT) && through >= past)
    });
    let TraceEvent::RaftCompacted { through, .. } = cut else {
        unreachable!("found by its event");
    };
    through
}

/// The run on one seed: `second` is given P from after the split by a snapshot, and then `first`
/// loses its store.
///
/// # Panics
///
/// A step of the run did not happen on a live cluster. The message names the seed.
#[must_use]
pub fn run_by_a_snapshot(seed: u64, variants: RangeVariants) -> FirstCopyLost {
    let configs = (1..=BOOTSTRAP).map(|id| server_config_of(id, variants, Shape::Overlap));
    let mut cluster = Cluster::with_sim(config(seed), configs, start);
    let first = leader_of_range(&cluster.sim, PARENT);
    let mut others: Vec<u64> = (1..=BOOTSTRAP).filter(|id| *id != first).collect();
    if moirae_sched::stream(seed, "split-first-copy").below(2) == 1 {
        others.reverse();
    }
    let [second, behind] = others[..] else {
        unreachable!("three nodes have P");
    };
    let [at_first, at_second, at_behind] = [first, second, behind].map(|id| cluster.node(id).0);
    let done = Reply::Outcome(Outcome::Done);
    for (place, key) in RIGHT_KEYS.iter().enumerate() {
        let answer = cluster.call(PARENT, put(key, written(place)));
        assert_eq!(answer, done, "seed {seed}: the write of {key}");
    }

    // 1. The split is committed on `second`'s word, and `second` does not hear of it.
    cluster.isolate(at_behind);
    cluster.sim.run_for(SETTLE);
    let mut seen = cluster.sim.trace_len();
    let ask = Command::Split {
        key: Bytes::from_static(SPLIT_KEY.as_bytes()),
        right: 0,
    };
    let (seq, _) = cluster.send_at(PARENT, ask, server_addr(first));
    let what = "P's leader did not propose the split";
    let asked = step_until(&mut cluster.sim, &mut seen, what, |record| {
        matches!(record.event, TraceEvent::RaftProposed {
            range: PARENT, client: OPERATOR, seq: of, ..
        } if of == seq)
    });
    let TraceEvent::RaftProposed { index: split, .. } = asked else {
        unreachable!("found by its event");
    };
    for value in 0..WRITES_AFTER {
        let write = put(LEFT_KEY, Bytes::from(vec![value]));
        let _ = cluster.send_at(PARENT, write, server_addr(first));
    }
    let what = "the second node did not get the split's entry";
    step_until(&mut cluster.sim, &mut seen, what, |record| {
        matches!(record.event, TraceEvent::RaftAppend { server, range: PARENT, index, .. }
            if server == second && index >= split)
    });
    cluster.sim.block(at_first, at_second);

    // 2. `first` cuts its log at the split, and `behind` is given P from after it.
    until_cut(&mut cluster, &mut seen, first, split);
    cluster.sim.heal();
    apart(&mut cluster, first, second);
    apart(&mut cluster, behind, second);
    let limit = |cluster: &mut Cluster, to: NodeId| {
        cluster.sim.limit_frames(at_first, to, LEFT_FRAME);
    };
    limit(&mut cluster, at_behind);
    until_fed(&mut cluster, &mut seen, behind, split);

    // 3. `first` cuts its log past what `second` has, and `second` is given P from after that.
    let records = cluster.sim.trace();
    let has = records.iter().filter_map(|record| {
        let TraceEvent::RaftAppend {
            server,
            range: PARENT,
            index,
            ..
        } = record.event
        else {
            return None;
        };
        (server == second).then_some(index)
    });
    let has = has.max().unwrap_or(split);
    let through = until_cut(&mut cluster, &mut seen, first, has + 1);
    cluster.sim.heal();
    limit(&mut cluster, at_behind);
    limit(&mut cluster, at_second);
    until_fed(&mut cluster, &mut seen, second, through);

    // 4. `first` loses its store.
    let right = super::split_of(&cluster.sim.trace());
    let (_, right) = right.unwrap_or_else(|| panic!("seed {seed}: P did not split"));
    cluster.sim.crash(at_first);
    let loss = cluster.sim.trace_len();
    cluster.sim.heal();
    cluster.sim.restart(at_first);
    let (env, config) = (cluster.sim.env(at_first), cluster.node(first).1);
    env.clone().spawn("node", async move {
        mark_store_lost(&env, &config.engine.dir, "lost by the run")
            .await
            .expect("the mark is written");
        let _ = ananke_shard::server::run(env, config).await;
    });
    cluster.sim.run_for(AFTER_THE_LOSS);
    let read = RIGHT_KEYS.map(|key| read(&mut cluster, right, key));
    FirstCopyLost {
        seed,
        first,
        second,
        behind,
        split,
        right,
        loss,
        read: read.to_vec(),
        records: cluster.sim.trace(),
    }
}

/// What the first node that answers a read of `key` in `range` with a value says.
fn read(cluster: &mut Cluster, range: u64, key: &str) -> Option<Bytes> {
    (1..=BOOTSTRAP).find_map(|id| {
        let get = Command::Get {
            key: Bytes::copy_from_slice(key.as_bytes()),
        };
        let (_, answer) = cluster.send_at(range, get, server_addr(id));
        cluster.sim.run_for(READ_WAIT);
        let answer = answer.lock().expect("no poison").take();
        match answer {
            Some(Reply::Outcome(Outcome::Value(value))) => value,
            _ => None,
        }
    })
}
