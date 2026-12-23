//! The linearizability checker (RAFT.md §4): a Wing-Gong search with Lowe's
//! partitioning and Horn and Kroening's memoisation, over the client operations a
//! trace records, in the shape of porcupine.
//!
//! The history is the `ClientInvoke` and `ClientReturn` pairs of a trace with their
//! global virtual times. An operation that never returned is pending: it may be
//! linearized anywhere after its invocation, or left out. The trace closes most of
//! them: a leader traces which entry a request became (`RaftProposed`), and an
//! abandoned operation whose entry applied took effect then, with a result the
//! client never saw, so it returns at the apply with an unknown result; one no
//! leader ever proposed cannot have taken effect and leaves the history; one
//! proposed but never applied stays pending. A pending operation is a candidate at
//! every step of the search, so closing them is what keeps the search small.
//!
//! An entry is an entry of one Raft group, so the closure is keyed by `(range,
//! index, term)` (SHARD.md §9): a trace of several groups holds an entry (5, 2) in
//! each of them, and an operation proposed at (5, 2) in one range must not be
//! closed — given a return time it never had — by another range's apply of its own
//! (5, 2). Nothing else about the search knows of ranges: the model is a product of
//! independent registers and a key's register is one register whichever range
//! served it, so a split, a merge or a move changes no partition (SHARD.md §9).
//!
//! Two more things the closure reads, since routing (SHARD.md §3, §9;
//! D-097). An operation's proposals are gathered by `invoked`: a write refused with
//! `RangeMismatch` is sent again under a fresh sequence number, each `ClientSend`
//! names the `seq` of its operation's `ClientInvoke`, and a `RaftProposed` under a
//! resend's `seq` joins the proposals of the operation that `seq`'s `ClientSend`
//! names — a send with no `ClientSend` is its own operation's, as every send was
//! before. And only an apply whose effect is `applied` closes an operation: `applied`
//! is any client command executed within its span, whatever it wrote, so a `Cas`
//! whose compare failed still closes its operation; an operation whose every
//! proposal applied to another effect did not take effect and leaves the history, as
//! one never proposed does; one with a proposal never applied stays pending.
//!
//! Single-key operations partition by key, since the store is a product of
//! independent registers, so each key is searched on its own: a state is the set of
//! operations linearized so far and the register's value, and a state seen once is
//! not searched twice. The search has a budget of states per key; a key that
//! exhausts it is reported as such, distinct from a violation, and the correct
//! server must never reach it. A violation names the key, how far the search got,
//! and the operations it could not place.
//!
//! One reduction keeps that search out of the exponential (D-080). A candidate that
//! only *reads* the register — a get, or a compare-and-set known to have found
//! something other than what it expected — leaves the value as it found it and has
//! its result settled by the value alone. Such an operation never needs a branch
//! point: if any linearization of the rest exists, one exists with that read first.
//! `reads_only` carries the exchange argument. So every read-only candidate is
//! committed at once, with no alternative kept, and the search branches only over
//! the operations that write. Without it a window of *w* concurrent reads of one
//! value is 2^w states that the memo cannot collapse, because each is a genuinely
//! different set of linearized operations reaching the same register value; with it
//! the window is one state. This is Wing and Gong's search under a partial-order
//! reduction, and it is what makes the checker's cost track the number of writes in
//! a window rather than the number of operations.
//!
//! Each key's search leaves a timeline of (time, value) for the linearization it
//! found, so a multi-key read can later be checked against every key it covers.

use std::collections::{BTreeMap, BTreeSet};

use ananke_env::sim::TraceRecord;
use ananke_env::{ApplyEffect, ClientOp, ClientResult, Instant, TraceEvent};
use bytes::Bytes;

/// One entry of one Raft group, as `(range, index, term)`: what a proposal names
/// and what an apply closes (SHARD.md §9). With several groups in one trace the
/// index and the term alone name an entry in each of them.
// PROPOSED(D-071): the history's closure keyed by (range, index, term).
type EntryId = (u64, u64, u64);

/// One client operation of the history.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Op {
    /// The client process.
    pub process: u64,
    /// The operation's number within the process.
    pub seq: u64,
    /// When it was invoked.
    pub call: Instant,
    /// When it returned; `None` for a pending operation.
    pub ret: Option<Instant>,
    /// What it was.
    pub op: ClientOp,
    /// What it returned; `None` for a pending operation.
    pub result: Option<ClientResult>,
}

/// The operations of a run.
#[derive(Clone, Debug, Default)]
pub struct History {
    /// Every operation, in invocation order.
    pub ops: Vec<Op>,
    /// Abandoned operations closed at the apply of their entry.
    pub closed_by_apply: usize,
    /// Abandoned operations no leader proposed, left out.
    pub never_proposed: usize,
    /// Abandoned operations whose every proposal applied to an effect other than
    /// `applied`, left out.
    // PROPOSED(D-144): counted apart from `never_proposed`.
    pub applied_as_nothing: usize,
}

impl History {
    /// The client operations a trace records, paired by process and sequence
    /// number, with abandoned operations closed by their entries' fate as the module
    /// documentation says.
    #[must_use]
    pub fn from_trace(records: &[TraceRecord]) -> Self {
        let mut ops: Vec<Op> = Vec::new();
        let mut open: BTreeMap<(u64, u64), usize> = BTreeMap::new();
        // The proposals and the applies are keyed by (range, index, term): an entry
        // is an entry *of one group*, and with several groups in one trace an
        // operation proposed at (5, 2) in one range would otherwise be closed by
        // the first apply of (5, 2) in any range (SHARD.md §9; §11, env 9).
        // PROPOSED(D-071): the history's closure keyed by (range, index, term).
        let mut proposed: BTreeMap<(u64, u64), Vec<EntryId>> = BTreeMap::new();
        let mut applied_at: BTreeMap<EntryId, Instant> = BTreeMap::new();
        // Each send's operation, by (client, seq): what a resend's proposals are
        // gathered under (SHARD.md §9).
        // D-097
        let mut invoked_by: BTreeMap<(u64, u64), u64> = BTreeMap::new();
        // Entries that applied to an effect other than `applied`: a proposal that did
        // not take effect (SHARD.md §9).
        // D-097
        let mut applied_as_nothing: BTreeSet<EntryId> = BTreeSet::new();
        for record in records {
            match &record.event {
                TraceEvent::ClientSend {
                    client,
                    seq,
                    invoked,
                    ..
                } => {
                    invoked_by.insert((*client, *seq), *invoked);
                }
                TraceEvent::ClientInvoke { client, seq, op } => {
                    open.insert((*client, *seq), ops.len());
                    ops.push(Op {
                        process: *client,
                        seq: *seq,
                        call: record.at,
                        ret: None,
                        op: op.clone(),
                        result: None,
                    });
                }
                TraceEvent::ClientReturn {
                    client,
                    seq,
                    result,
                } => {
                    if let Some(at) = open.remove(&(*client, *seq)) {
                        ops[at].ret = Some(record.at);
                        ops[at].result = Some(result.clone());
                    }
                }
                TraceEvent::RaftProposed {
                    range,
                    client,
                    seq,
                    index,
                    term,
                    ..
                } => {
                    let invoked = invoked_by.get(&(*client, *seq)).copied().unwrap_or(*seq);
                    proposed
                        .entry((*client, invoked))
                        .or_default()
                        .push((*range, *index, *term));
                }
                TraceEvent::RaftApply {
                    range,
                    index,
                    entry_term,
                    effect,
                    ..
                } => {
                    let entry = (*range, *index, *entry_term);
                    if *effect == ApplyEffect::Applied {
                        applied_at.entry(entry).or_insert(record.at);
                    } else {
                        applied_as_nothing.insert(entry);
                    }
                }
                _ => {}
            }
        }
        let mut closed_by_apply = 0;
        let mut never_proposed = 0;
        let mut left_as_nothing = 0;
        let mut kept = Vec::with_capacity(ops.len());
        for mut op in ops {
            if op.ret.is_none() {
                match proposed.get(&(op.process, op.seq)) {
                    None => {
                        never_proposed += 1;
                        continue;
                    }
                    Some(entries) => {
                        if let Some(at) = entries.iter().filter_map(|e| applied_at.get(e)).min() {
                            op.ret = Some(*at);
                            closed_by_apply += 1;
                        } else if entries.iter().all(|e| applied_as_nothing.contains(e)) {
                            // Every proposal applied to an effect other than
                            // `applied`: the operation did not take effect and leaves
                            // the history (SHARD.md §9).
                            // PROPOSED(D-144): counted as applied as nothing, not as
                            // never proposed.
                            left_as_nothing += 1;
                            continue;
                        }
                    }
                }
            }
            kept.push(op);
        }
        Self {
            ops: kept,
            closed_by_apply,
            never_proposed,
            // A count of operations; the set of that name above holds entries.
            applied_as_nothing: left_as_nothing,
        }
    }

    /// How many operations returned.
    #[must_use]
    pub fn completed(&self) -> usize {
        self.ops.iter().filter(|op| op.ret.is_some()).count()
    }

    /// How many operations are pending.
    #[must_use]
    pub fn pending(&self) -> usize {
        self.ops.len() - self.completed()
    }
}

/// A key's value over time under the linearization found: each change, as (the
/// time it took effect, the value from then on). The value before the first change
/// is absent.
pub type Timeline = Vec<(Instant, Option<Bytes>)>;

/// How many states one key's search may visit.
pub const BUDGET: usize = 2_000_000;

/// A history that is not linearizable, or one whose search ran out of budget.
#[derive(Clone, Debug)]
pub struct Violation {
    /// The key whose operations have no linearization.
    pub key: Bytes,
    /// How many of the key's operations there are.
    pub ops: usize,
    /// The most operations any path of the search linearized.
    pub deepest: usize,
    /// The operations the search could not place at its deepest point, by
    /// invocation: the earliest few.
    pub stuck: Vec<Op>,
    /// Whether the search stopped at [`BUDGET`] rather than at the end.
    pub exhausted: bool,
}

impl std::fmt::Display for Violation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "linearizability: key {:?}: {} of {} operations placed{}; could not place",
            String::from_utf8_lossy(&self.key),
            self.deepest,
            self.ops,
            if self.exhausted {
                " before the search budget ran out"
            } else {
                ""
            }
        )?;
        for op in self.stuck.iter().take(4) {
            write!(
                f,
                " [{}/{} {} {:?}..{:?} -> {:?}]",
                op.process,
                op.seq,
                op.op.name(),
                op.call,
                op.ret,
                op.result
            )?;
        }
        Ok(())
    }
}

/// Checks every key's operations and returns each key's timeline.
///
/// # Errors
///
/// The first key with no linearization, or whose search ran out of budget.
pub fn check(history: &History) -> Result<BTreeMap<Bytes, Timeline>, Violation> {
    let mut by_key: BTreeMap<Bytes, Vec<&Op>> = BTreeMap::new();
    for op in &history.ops {
        by_key.entry(op.op.key().clone()).or_default().push(op);
    }
    let mut timelines = BTreeMap::new();
    for (key, mut ops) in by_key {
        ops.sort_by_key(|op| op.call);
        match linearize(&ops) {
            Ok(order) => {
                timelines.insert(key, timeline(&ops, &order));
            }
            Err(stuck) => {
                return Err(Violation {
                    key,
                    ops: ops.len(),
                    deepest: stuck.deepest,
                    stuck: stuck.stuck.iter().map(|&i| ops[i].clone()).collect(),
                    exhausted: stuck.exhausted,
                });
            }
        }
    }
    Ok(timelines)
}

/// The value after `op` runs on `value`, or `None` when its result contradicts
/// that. A pending operation, with no result, always runs.
fn apply(
    op: &ClientOp,
    result: Option<&ClientResult>,
    value: &Option<Bytes>,
) -> Option<Option<Bytes>> {
    match op {
        ClientOp::Put { value: new, .. } => match result {
            None | Some(ClientResult::Done) => Some(Some(new.clone())),
            Some(_) => None,
        },
        ClientOp::Delete { .. } => match result {
            None | Some(ClientResult::Done) => Some(None),
            Some(_) => None,
        },
        ClientOp::Get { .. } => match result {
            None => Some(value.clone()),
            Some(ClientResult::Value(got)) => (got == value).then(|| value.clone()),
            Some(_) => None,
        },
        ClientOp::Cas {
            expect, value: new, ..
        } => {
            let swaps = value == expect;
            let after = if swaps {
                Some(new.clone())
            } else {
                value.clone()
            };
            match result {
                None => Some(after),
                Some(ClientResult::Swapped(swapped)) => (*swapped == swaps).then_some(after),
                Some(_) => None,
            }
        }
    }
}

/// Whether `op` is *read-only* at `value`: it applies there, it leaves the value
/// exactly as it found it, and its result is settled by that value alone.
///
/// The search commits such an operation without keeping an alternative (D-080), so
/// the exchange argument matters. Let `o` be a read-only candidate at a state, and
/// suppose some linearization `L` of the unlinearized operations exists from there.
///
/// * `o` may go first in the real-time order. `o` is a candidate, so `o.call` is at
///   or before the earliest return among the unlinearized operations; every `x` in
///   `L` therefore has `o.call <= x.ret`, and real-time order forbids `o` before `x`
///   only when `x.ret < o.call`.
/// * `o` may go first in the value order. `o` does not write, so every other
///   operation of `L` sees exactly the values it saw before, in the same order; and
///   `o` itself applies at the state's value, which is what this function checked.
/// * So `L` with `o` moved to the front — or, when `o` is pending and `L` left it
///   out, `o` prepended to `L` — is a linearization too.
///
/// The second point is why the two cases below are the only ones. A put or a delete
/// writes. A compare-and-set that swapped writes. A compare-and-set with **no**
/// result (abandoned, closed at its entry's apply) is not read-only either, even
/// where it happens not to swap at this value: deferred, it may meet a different
/// value, swap there, and be the write a later read needs — so moving it earlier
/// changes the value order, and the exchange argument does not hold for it.
fn reads_only(op: &Op, value: &Option<Bytes>) -> bool {
    match (&op.op, &op.result) {
        // A get never writes. With a result it must have seen this value, which
        // `apply` checks; abandoned, with no result, it matches whatever it meets.
        (ClientOp::Get { .. }, _) => apply(&op.op, op.result.as_ref(), value).is_some(),
        // A compare-and-set that is known not to have swapped is a read assertion:
        // it applies only where the value differs from what it expected, and it
        // leaves that value alone.
        (ClientOp::Cas { .. }, Some(ClientResult::Swapped(false))) => {
            apply(&op.op, op.result.as_ref(), value).is_some()
        }
        _ => false,
    }
}

fn bit(mask: &[u64], i: usize) -> bool {
    mask[i / 64] & (1 << (i % 64)) != 0
}

fn set(mask: &mut [u64], i: usize, on: bool) {
    if on {
        mask[i / 64] |= 1 << (i % 64);
    } else {
        mask[i / 64] &= !(1 << (i % 64));
    }
}

/// Where a failed search got to.
struct Stuck {
    deepest: usize,
    stuck: Vec<usize>,
    exhausted: bool,
}

/// The search state for one key.
struct Search<'a> {
    ops: &'a [&'a Op],
    mask: Vec<u64>,
    value: Option<Bytes>,
    order: Vec<usize>,
    seen: BTreeSet<(Vec<u64>, Option<Bytes>)>,
    budget: usize,
    deepest: usize,
    stuck: Vec<usize>,
}

impl Search<'_> {
    /// Whether every completed operation is linearized.
    fn done(&self) -> bool {
        (0..self.ops.len()).all(|i| bit(&self.mask, i) || self.ops[i].ret.is_none())
    }

    /// `Some(found)` when the search ended, `None` when the budget ran out.
    fn dfs(&mut self) -> Option<bool> {
        if self.done() {
            return Some(true);
        }
        if self.budget == 0 {
            return None;
        }
        self.budget -= 1;
        if !self.seen.insert((self.mask.clone(), self.value.clone())) {
            return Some(false);
        }
        // An operation may go next only if no unlinearized operation returned before
        // it was invoked. Completed operations are tried before pending ones, since
        // a pending one is a candidate at every step.
        //
        // PROPOSED(D-080): the read-only candidates go first, together, with no
        // branch point kept.
        let min_ret = (0..self.ops.len())
            .filter(|&i| !bit(&self.mask, i))
            .filter_map(|i| self.ops[i].ret)
            .min();
        let candidates: Vec<usize> = (0..self.ops.len())
            .filter(|&i| !bit(&self.mask, i))
            .filter(|&i| min_ret.is_none_or(|ret| self.ops[i].call <= ret))
            .collect();
        if self.order.len() >= self.deepest {
            self.deepest = self.order.len();
            self.stuck = candidates.clone();
        }
        // Every read-only candidate goes now, together, and no alternative is kept
        // (D-080). Taking one leaves the value alone, so the others are read-only
        // still; and it only drops an operation from the unlinearized set, which can
        // only move `min_ret` later, so the others are candidates still.
        let forced: Vec<usize> = candidates
            .iter()
            .copied()
            .filter(|&i| reads_only(self.ops[i], &self.value))
            .collect();
        if !forced.is_empty() {
            for &i in &forced {
                set(&mut self.mask, i, true);
                self.order.push(i);
            }
            let found = self.dfs();
            if found != Some(true) {
                for &i in forced.iter().rev() {
                    self.order.pop();
                    set(&mut self.mask, i, false);
                }
            }
            return found;
        }
        let (completed, pending): (Vec<usize>, Vec<usize>) = candidates
            .into_iter()
            .partition(|&i| self.ops[i].ret.is_some());
        for i in completed.into_iter().chain(pending) {
            let op = self.ops[i];
            let Some(after) = apply(&op.op, op.result.as_ref(), &self.value) else {
                continue;
            };
            set(&mut self.mask, i, true);
            self.order.push(i);
            let before = std::mem::replace(&mut self.value, after);
            match self.dfs() {
                Some(true) => return Some(true),
                Some(false) => {}
                None => return None,
            }
            self.value = before;
            self.order.pop();
            set(&mut self.mask, i, false);
        }
        Some(false)
    }
}

/// A linearization of `ops`, as positions in the order they take effect, if one
/// exists. Pending operations left out are not in it.
fn linearize(ops: &[&Op]) -> Result<Vec<usize>, Stuck> {
    let mut search = Search {
        ops,
        mask: vec![0; ops.len().div_ceil(64)],
        value: None,
        order: Vec::new(),
        seen: BTreeSet::new(),
        budget: BUDGET,
        deepest: 0,
        stuck: Vec::new(),
    };
    match search.dfs() {
        Some(true) => Ok(search.order),
        Some(false) => Err(Stuck {
            deepest: search.deepest,
            stuck: search.stuck,
            exhausted: false,
        }),
        None => Err(Stuck {
            deepest: search.deepest,
            stuck: search.stuck,
            exhausted: true,
        }),
    }
}

/// The timeline of the linearization `order`: each operation takes effect at its
/// invocation or right after the operation before it, whichever is later, which is
/// inside its window by construction.
fn timeline(ops: &[&Op], order: &[usize]) -> Timeline {
    let mut value: Option<Bytes> = None;
    let mut at = Instant::ZERO;
    let mut out = Vec::new();
    for &i in order {
        let op = ops[i];
        at = at.max(op.call);
        let after =
            apply(&op.op, op.result.as_ref(), &value).expect("the order is a linearization");
        if after != value {
            out.push((at, after.clone()));
            value = after;
        }
    }
    out
}

