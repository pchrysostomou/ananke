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
//! The checker replays each key's successful order, checks completed operations and
//! their real-time intervals, and returns the verdict (D-199). A caller that needs
//! a witness first appears with the distributed scan in Phase 5 (SHARD.md Q35).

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

/// Checks every key's operations and verifies each successful search witness.
///
/// # Errors
///
/// The first key with no linearization, or whose search ran out of budget.
///
/// # Panics
///
/// If the search returns an invalid witness, naming the key and offending operation.
pub fn check(history: &History) -> Result<(), Violation> {
    check_with(history, |_, _, _| {})
}

fn check_with(
    history: &History,
    mut changed: impl FnMut(&Bytes, Instant, &Option<Bytes>),
) -> Result<(), Violation> {
    let mut by_key: BTreeMap<Bytes, Vec<&Op>> = BTreeMap::new();
    for op in &history.ops {
        by_key.entry(op.op.key().clone()).or_default().push(op);
    }
    for (key, mut ops) in by_key {
        ops.sort_by_key(|op| op.call);
        match linearize(&ops) {
            Ok(order) => {
                verify_order(&key, &ops, &order, &mut changed);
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
    Ok(())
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

// D-199: the earliest instant at which each operation can follow its predecessor
// must fit inside its own interval. Operations at the same instant may be ordered
// either way. The model itself decides whether this operation's result is legal.
fn verify_order(
    key: &Bytes,
    ops: &[&Op],
    order: &[usize],
    changed: &mut impl FnMut(&Bytes, Instant, &Option<Bytes>),
) {
    let mut placed = vec![false; ops.len()];
    let mut at = Instant::ZERO;
    let mut value = None;
    for &index in order {
        let Some(&op) = ops.get(index) else {
            panic!(
                "invalid linearization witness for key {key:?}: unknown operation index {index}"
            );
        };
        assert!(
            !placed[index],
            "invalid linearization witness for key {key:?}: duplicate operation {op:?}"
        );
        placed[index] = true;
        at = at.max(op.call);
        assert!(
            op.ret.is_none_or(|ret| at <= ret),
            "invalid linearization witness for key {key:?}: operation {op:?} returned before its position at {at:?}"
        );
        let after = apply(&op.op, op.result.as_ref(), &value).unwrap_or_else(|| {
            panic!("invalid linearization witness for key {key:?}: operation {op:?} cannot apply at value {value:?}")
        });
        if after != value {
            changed(key, at, &after);
            value = after;
        }
    }
    if let Some((_, op)) = ops
        .iter()
        .enumerate()
        .find(|(i, op)| op.ret.is_some() && !placed[*i])
    {
        panic!("invalid linearization witness for key {key:?}: missing completed operation {op:?}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ananke_env::{ApplyEffect, NodeId};
    use std::time::Duration;

    // Existing witness regressions assert the values and virtual instants of the
    // transitions observed by the same verification that the public checker runs.
    fn checked_changes(history: &History) -> BTreeMap<Bytes, Vec<(Instant, Option<Bytes>)>> {
        let mut changes = BTreeMap::<_, Vec<_>>::new();
        check_with(history, |key, at, value| {
            changes
                .entry(key.clone())
                .or_default()
                .push((at, value.clone()));
        })
        .unwrap();
        changes
    }

    fn at(ms: u64) -> Instant {
        Instant::ZERO + Duration::from_millis(ms)
    }

    fn b(s: &str) -> Bytes {
        Bytes::from(s.to_owned())
    }

    fn put(process: u64, call: u64, ret: Option<u64>, value: &str) -> Op {
        Op {
            process,
            seq: call,
            call: at(call),
            ret: ret.map(at),
            op: ClientOp::Put {
                key: b("k"),
                value: b(value),
            },
            result: ret.map(|_| ClientResult::Done),
        }
    }

    fn del(process: u64, call: u64, ret: Option<u64>) -> Op {
        Op {
            process,
            seq: call,
            call: at(call),
            ret: ret.map(at),
            op: ClientOp::Delete { key: b("k") },
            result: ret.map(|_| ClientResult::Done),
        }
    }

    fn get(process: u64, call: u64, ret: u64, value: Option<&str>) -> Op {
        Op {
            process,
            seq: call,
            call: at(call),
            ret: Some(at(ret)),
            op: ClientOp::Get { key: b("k") },
            result: Some(ClientResult::Value(value.map(b))),
        }
    }

    fn cas(
        process: u64,
        call: u64,
        ret: u64,
        expect: Option<&str>,
        value: &str,
        swapped: bool,
    ) -> Op {
        Op {
            process,
            seq: call,
            call: at(call),
            ret: Some(at(ret)),
            op: ClientOp::Cas {
                key: b("k"),
                expect: expect.map(b),
                value: b(value),
            },
            result: Some(ClientResult::Swapped(swapped)),
        }
    }

    fn history(ops: Vec<Op>) -> History {
        History {
            ops,
            ..History::default()
        }
    }

    #[test]
    fn a_sequential_history_is_linearizable_and_leaves_a_timeline() {
        let h = history(vec![
            put(1, 0, Some(1), "a"),
            get(1, 2, 3, Some("a")),
            cas(1, 4, 5, Some("a"), "b", true),
            get(2, 6, 7, Some("b")),
        ]);
        let timelines = checked_changes(&h);
        assert_eq!(
            timelines[&b("k")],
            vec![(at(0), Some(b("a"))), (at(4), Some(b("b")))]
        );
    }

    #[test]
    fn a_stale_read_is_a_violation_with_the_shortest_prefix() {
        let h = history(vec![
            put(1, 0, Some(1), "a"),
            put(1, 2, Some(3), "b"),
            get(2, 4, 5, Some("a")),
            get(2, 6, 7, Some("b")),
        ]);
        let violation = check(&h).unwrap_err();
        assert_eq!(
            (violation.deepest, violation.exhausted),
            (2, false),
            "{violation}"
        );
    }

    #[test]
    fn concurrent_operations_may_take_effect_in_either_order() {
        // The put and the get overlap: the get may see either value.
        for seen in [None, Some("a")] {
            let h = history(vec![put(1, 0, Some(5), "a"), get(2, 1, 4, seen)]);
            check(&h).unwrap();
        }
    }

    #[test]
    fn a_pending_write_may_or_may_not_have_happened() {
        let seen_later = history(vec![put(1, 0, None, "a"), get(2, 5, 6, Some("a"))]);
        check(&seen_later).unwrap();
        let never_seen = history(vec![put(1, 0, None, "a"), get(2, 5, 6, None)]);
        check(&never_seen).unwrap();
        // But not both: once seen, it happened.
        let both = history(vec![
            put(1, 0, None, "a"),
            get(2, 5, 6, Some("a")),
            get(2, 7, 8, None),
        ]);
        assert!(check(&both).is_err());
    }

    #[test]
    fn a_double_apply_shows_as_a_wrong_swap() {
        let h = history(vec![
            put(1, 0, Some(1), "a"),
            cas(1, 2, 3, Some("a"), "b", true),
            cas(2, 4, 5, Some("a"), "b", true),
        ]);
        assert!(check(&h).is_err());
        let ok = history(vec![
            put(1, 0, Some(1), "a"),
            cas(1, 2, 3, Some("a"), "b", true),
            cas(2, 4, 5, Some("a"), "b", false),
        ]);
        check(&ok).unwrap();
    }

    #[test]
    fn a_value_nobody_wrote_is_a_violation() {
        let h = history(vec![put(1, 0, Some(1), "a"), get(2, 2, 3, Some("z"))]);
        assert!(check(&h).is_err());
    }

    /// A write that returned and a read wholly after it that did not see it, with
    /// nothing in between to have overwritten it: the write was lost.
    #[test]
    fn a_lost_write_is_a_violation() {
        let h = history(vec![put(1, 0, Some(1), "a"), get(2, 2, 3, None)]);
        assert!(check(&h).is_err(), "a lost write was accepted");
        // The same two with the read concurrent with the write is fine: it may have
        // taken effect after the read.
        let concurrent = history(vec![put(1, 0, Some(4), "a"), get(2, 2, 3, None)]);
        check(&concurrent).unwrap();
    }

    // The tests below pin D-080's reduction: which candidates the search may commit
    // without keeping an alternative, and that committing them hides nothing. Each
    // fails under a different way of getting [`reads_only`] wrong; the entry's
    // mutation table names which.

    /// A read is committed outright only where it saw *this* value. The same two
    /// writes with a read that matches are linearizable; with a stale one they are
    /// not, and the stale read must not be forced past the mismatch.
    #[test]
    fn a_read_is_forced_only_where_it_saw_this_value() {
        let fresh = history(vec![
            put(1, 0, Some(1), "a"),
            put(1, 2, Some(3), "b"),
            get(2, 4, 5, Some("b")),
        ]);
        check(&fresh).unwrap();
        let stale = history(vec![
            put(1, 0, Some(1), "a"),
            put(1, 2, Some(3), "b"),
            get(2, 4, 5, Some("a")),
        ]);
        assert!(
            check(&stale).is_err(),
            "a stale read was forced past its value"
        );
    }

    /// A put writes, so it is never committed as a read and its value is never
    /// dropped: the read after it sees what it wrote, and the timeline holds it.
    #[test]
    fn a_write_is_never_forced_so_its_value_is_never_lost() {
        let h = history(vec![put(1, 0, Some(1), "a"), get(2, 2, 3, Some("a"))]);
        let timelines = checked_changes(&h);
        assert_eq!(timelines[&b("k")], vec![(at(0), Some(b("a")))]);
        // A delete writes too.
        let deleted = history(vec![
            put(1, 0, Some(1), "a"),
            del(1, 2, Some(3)),
            get(2, 4, 5, None),
        ]);
        check(&deleted).unwrap();
    }

    /// A compare-and-set that swapped writes, so it is not read-only: the read
    /// concurrent with it may go first, but the swap must still take effect for the
    /// read after it.
    #[test]
    fn a_swapping_compare_and_set_is_not_read_only() {
        let h = history(vec![
            cas(1, 0, 10, None, "b", true),
            get(2, 1, 2, None),
            get(3, 20, 21, Some("b")),
        ]);
        check(&h).unwrap();
    }

    /// A compare-and-set abandoned before its result is not read-only either, even
    /// where it would not swap at the value in hand: deferred it meets `"b"`, swaps
    /// there, and is the write the last read needs.
    #[test]
    fn an_abandoned_compare_and_set_is_not_read_only() {
        let mut abandoned = cas(1, 0, 10, Some("b"), "c", true);
        abandoned.result = None;
        let h = history(vec![
            abandoned,
            put(2, 1, Some(2), "b"),
            get(3, 20, 21, Some("c")),
        ]);
        check(&h).unwrap();
    }

    /// Committing a window of reads outright hides no violation after it: the three
    /// concurrent reads of `"a"` all go, and the read of a value nobody wrote is
    /// still caught.
    #[test]
    fn forcing_a_window_of_reads_hides_no_later_violation() {
        let window = vec![
            put(1, 0, Some(1), "a"),
            get(2, 2, 3, Some("a")),
            get(3, 2, 3, Some("a")),
            get(4, 2, 3, Some("a")),
        ];
        check(&history(window.clone())).unwrap();
        let mut with_violation = window;
        with_violation.push(get(5, 4, 5, Some("z")));
        assert!(
            check(&history(with_violation)).is_err(),
            "a window of forced reads swallowed the violation after it"
        );
    }

    /// A window wider than the mask's first word, of reads of one value, with the
    /// writes on either side still ordered and the timeline right.
    ///
    /// It is **not** evidence for D-080's reduction, and must not be read as any:
    /// it passes unchanged with the reduction removed, because a depth-first search
    /// that tries its candidates in index order walks these 80 reads without ever
    /// taking a second branch. What it pins is the mask spanning more than one word
    /// and the timeline of a window that wide. The evidence for the reduction is
    /// `seeds_3085_and_4065_which_the_nightly_found_linearize_inside_the_budget` in
    /// `sim/tests/raft.rs`, which is the only test the reduction's removal fails.
    #[test]
    fn a_wide_window_of_concurrent_reads_is_decided() {
        let mut ops = vec![put(1, 0, Some(1), "a")];
        ops.extend((0..80u64).map(|i| get(10 + i, 2, 400, Some("a"))));
        ops.push(put(1, 3, Some(401), "b"));
        ops.push(get(999, 402, 403, Some("b")));
        let timelines = checked_changes(&history(ops));
        assert_eq!(
            timelines[&b("k")],
            vec![(at(0), Some(b("a"))), (at(3), Some(b("b")))]
        );
    }

    /// A compare-and-set is committed as a read assertion only where its own result
    /// holds: it must be known not to have swapped **and** meet a value it would not
    /// have swapped at. The two come apart on one history, and this is it.
    ///
    /// The register is absent and the operation expected it to be absent, so it
    /// would have swapped, and it reported that it did not. Nothing can place it,
    /// and the search must not commit it outright on the strength of its result
    /// alone. Without the check on the value this history is called linearizable.
    ///
    /// It is a one-sided pin, deliberately: it fails when [`reads_only`] forces too
    /// much, and it passes when [`reads_only`] refuses too much — with no
    /// compare-and-set counted read-only at all, this and every other test here
    /// stays green. That direction is the harmless one. Refusing to commit an
    /// operation that is in fact read-only only makes the search branch where it
    /// could have committed: it costs states and can never cost soundness. Nothing
    /// in the tree measures that cost, since the module exposes no state counter
    /// (D-080), so a reduction that quietly stopped firing would show as the tail
    /// coming back at the nightly rather than as a failing test.
    #[test]
    fn a_compare_and_set_that_reported_no_swap_is_not_forced_where_it_would_swap() {
        let contradicted = history(vec![cas(1, 0, 1, None, "b", false)]);
        assert!(
            check(&contradicted).is_err(),
            "a compare-and-set was committed as a read at a value its own result says \
             it would have swapped at"
        );
        // Where the register holds something else it did not swap, its result holds,
        // and it is the read assertion the search may commit outright.
        let consistent = history(vec![
            put(1, 0, Some(1), "a"),
            cas(2, 2, 3, None, "b", false),
        ]);
        check(&consistent).unwrap();
    }

    /// The forced commit is undone when the search backtracks past it.
    ///
    /// Both writes are concurrent, so either may go first. Taking `"a"` first forces
    /// `"b"` next — it is the only candidate — and the two reads of `"b"` are then
    /// committed outright, and the read of `"a"` at the end cannot be placed. The
    /// search must give those two reads back and find the other order, where `"b"`
    /// goes first, the same two reads are committed, and `"a"` is written after them.
    /// The timeline is asserted rather than the verdict alone, because it is what
    /// pins the order: with the forced commit left in place on the way out, the mask
    /// and the order carry operations the surviving path never placed.
    #[test]
    fn a_forced_window_is_undone_when_the_search_backtracks_past_it() {
        let h = history(vec![
            put(1, 0, Some(10), "a"),
            put(2, 1, Some(10), "b"),
            get(3, 2, 11, Some("b")),
            get(4, 2, 11, Some("b")),
            get(5, 20, 21, Some("a")),
        ]);
        let timelines = checked_changes(&h);
        assert_eq!(
            timelines[&b("k")],
            vec![(at(1), Some(b("b"))), (at(2), Some(b("a")))],
            "the search did not take the order that places the write of \"a\" last"
        );
    }

    /// The order a search returns is the linearization it claims to have found:
    /// every operation of the key exactly once, and a replay of it from an absent
    /// register applies at every step.
    ///
    /// The public checker verifies this witness too (D-199). This independent
    /// replay mixes forced reads with writes to pin the forced commit's bookkeeping.
    #[test]
    fn the_order_a_search_returns_replays_under_the_specification() {
        let ops = vec![
            put(1, 0, Some(1), "a"),
            get(2, 2, 3, Some("a")),
            get(3, 2, 3, Some("a")),
            get(4, 2, 3, Some("a")),
            cas(5, 4, 5, Some("a"), "b", true),
            get(6, 6, 7, Some("b")),
            cas(7, 8, 9, Some("a"), "c", false),
            del(8, 10, Some(11)),
            get(9, 12, 13, None),
        ];
        let refs: Vec<&Op> = ops.iter().collect();
        let Ok(order) = linearize(&refs) else {
            panic!("the history is linearizable, but the search did not place it")
        };
        assert_eq!(
            order.len(),
            ops.len(),
            "the order does not hold every operation: {order:?}"
        );
        let mut placed = vec![false; ops.len()];
        let mut value: Option<Bytes> = None;
        for &i in &order {
            assert!(!placed[i], "operation {i} is in the order twice: {order:?}");
            placed[i] = true;
            value = apply(&refs[i].op, refs[i].result.as_ref(), &value).unwrap_or_else(|| {
                panic!("the order does not replay: operation {i} does not apply at {value:?}")
            });
        }
        assert!(
            placed.iter().all(|&p| p),
            "an operation is missing from the order: {order:?}"
        );
    }

    #[test]
    fn invalid_witnesses_name_the_key_and_first_bad_operation() {
        let ops = [
            put(1, 0, Some(1), "a"),
            get(2, 0, 4, Some("a")),
            put(3, 5, None, "b"),
        ];
        let refs: Vec<_> = ops.iter().collect();
        let key = b("witness-fixture");
        verify_order(&key, &refs, &[0, 1], &mut |_, _, _| {});
        verify_order(&key, &refs, &[0, 1, 2], &mut |_, _, _| {});
        for (order, message, operation) in [
            (&[0][..], "missing completed operation", "process: 2"),
            (&[1, 0], "cannot apply at value", "process: 2"),
            (&[2, 0, 1], "returned before its position", "process: 1"),
            (&[0, 1, 2, 2], "duplicate operation", "process: 3"),
            (&[3], "unknown operation index 3", "index 3"),
        ] {
            let panic =
                std::panic::catch_unwind(|| verify_order(&key, &refs, order, &mut |_, _, _| {}))
                    .expect_err("the invalid witness passed");
            let text = panic.downcast_ref::<String>().unwrap();
            assert!(
                text.contains("witness-fixture")
                    && text.contains(message)
                    && text.contains(operation),
                "{text}"
            );
        }
    }

    /// A record of the trace at `ms`, decided then.
    fn record(ms: u64, event: TraceEvent) -> TraceRecord {
        TraceRecord {
            at: at(ms),
            decided: at(ms),
            node: Some(NodeId::new(1)),
            event,
        }
    }

    /// A trace of two ranges, with a write proposed in one of them and never
    /// applied there, and the other range's entry at the same (index, term)
    /// applied: the record the closure keyed by (index, term) alone would close
    /// the write at (SHARD.md §9).
    ///
    /// Every event of every sweep in this tree carries one range, so the two
    /// keyings say the same thing on every seed; this is the history that tells
    /// them apart. `applied_in` is the range whose apply is traced, and `effect`
    /// the effect it is traced with.
    fn two_range_trace(applied_in: u64, effect: ApplyEffect) -> Vec<TraceRecord> {
        vec![
            record(
                0,
                TraceEvent::ClientInvoke {
                    client: 1,
                    seq: 0,
                    op: ClientOp::Put {
                        key: b("k"),
                        value: b("a"),
                    },
                },
            ),
            record(
                10,
                TraceEvent::RaftProposed {
                    server: 1,
                    range: 2,
                    client: 1,
                    seq: 0,
                    index: 5,
                    term: 2,
                },
            ),
            record(
                50,
                TraceEvent::RaftApply {
                    server: 1,
                    range: applied_in,
                    index: 5,
                    entry_term: 2,
                    hash: 0xaa,
                    key: Some(b("k")),
                    effect,
                },
            ),
            record(
                100,
                TraceEvent::ClientInvoke {
                    client: 2,
                    seq: 0,
                    op: ClientOp::Get { key: b("k") },
                },
            ),
            record(
                110,
                TraceEvent::ClientReturn {
                    client: 2,
                    seq: 0,
                    result: ClientResult::Value(None),
                },
            ),
        ]
    }

    /// The write was proposed in range 2 and only range 3's entry at (5, 2)
    /// applied, so the write never took effect: it stays pending, and a later read
    /// seeing nothing is linearizable. A closure keyed by (index, term) alone would
    /// close it at range 3's apply, force it before the read, and report a
    /// violation of nothing.
    #[test]
    fn an_operations_proposal_is_closed_only_by_its_own_ranges_apply() {
        let history = History::from_trace(&two_range_trace(3, ApplyEffect::Applied));
        assert_eq!((history.closed_by_apply, history.pending()), (0, 1));
        check(&history).unwrap();
    }

    /// And the apply of the range it was proposed in closes it, as ever: the write
    /// took effect before the read, which saw nothing, and that is the violation.
    #[test]
    fn an_operations_proposal_is_closed_by_its_own_ranges_apply() {
        let history = History::from_trace(&two_range_trace(2, ApplyEffect::Applied));
        assert_eq!((history.closed_by_apply, history.pending()), (1, 0));
        assert!(check(&history).is_err(), "{history:?}");
    }

    // The tests below pin the closure's two rules from routing (SHARD.md §3, §9;
    // D-097): an operation's proposals are gathered by the `invoked` its sends name,
    // and only an apply whose effect is `applied` closes it. D-071 put both off to the
    // stage that could make them false, and D-097 built them with no test that fed
    // `from_trace` a `ClientSend` or an effect other than `applied`. Each fails under
    // at least one way of getting the closure wrong, and D-144's table names which.
    // PROPOSED(D-144)

    /// A trace of one abandoned write sent twice. Its first send goes to range 2,
    /// which proposes it at (5, 2) and applies it at 20 as `out_of_span`: the key is
    /// no longer range 2's. The client sends it again to range 3 under the fresh
    /// `seq` 1, whose `ClientSend` names `invoked` as its operation, and range 3
    /// proposes that at (7, 1) and applies it as `applied` at `resend_applied` on one
    /// replica and five milliseconds later on another, or never. Between the resend
    /// and its proposal a third client sends its own operation 1 under the same `seq`
    /// 1, a send the trace holds alone: a `seq` names an operation of its own
    /// client's. The writer never returns. A second client reads the key over `read`
    /// and sees `seen`.
    fn resent_trace(
        invoked: u64,
        resend_applied: Option<u64>,
        read: (u64, u64),
        seen: Option<&str>,
    ) -> Vec<TraceRecord> {
        let mut trace = vec![
            record(
                0,
                TraceEvent::ClientInvoke {
                    client: 1,
                    seq: 0,
                    op: ClientOp::Put {
                        key: b("k"),
                        value: b("a"),
                    },
                },
            ),
            record(
                1,
                TraceEvent::ClientSend {
                    client: 1,
                    seq: 0,
                    range: 2,
                    generation: 0,
                    to: 1,
                    invoked: 0,
                },
            ),
            record(
                10,
                TraceEvent::RaftProposed {
                    server: 1,
                    range: 2,
                    client: 1,
                    seq: 0,
                    index: 5,
                    term: 2,
                },
            ),
            record(
                20,
                TraceEvent::RaftApply {
                    server: 1,
                    range: 2,
                    index: 5,
                    entry_term: 2,
                    hash: 0xaa,
                    key: Some(b("k")),
                    effect: ApplyEffect::OutOfSpan,
                },
            ),
            record(
                22,
                TraceEvent::ClientSend {
                    client: 1,
                    seq: 1,
                    range: 3,
                    generation: 1,
                    to: 2,
                    invoked,
                },
            ),
            record(
                25,
                TraceEvent::ClientSend {
                    client: 3,
                    seq: 1,
                    range: 3,
                    generation: 1,
                    to: 2,
                    invoked: 1,
                },
            ),
            record(
                30,
                TraceEvent::RaftProposed {
                    server: 2,
                    range: 3,
                    client: 1,
                    seq: 1,
                    index: 7,
                    term: 1,
                },
            ),
            record(
                read.0,
                TraceEvent::ClientInvoke {
                    client: 2,
                    seq: 0,
                    op: ClientOp::Get { key: b("k") },
                },
            ),
            record(
                read.1,
                TraceEvent::ClientReturn {
                    client: 2,
                    seq: 0,
                    result: ClientResult::Value(seen.map(b)),
                },
            ),
        ];
        if let Some(ms) = resend_applied {
            for (server, ms) in [(2, ms), (3, ms + 5)] {
                trace.push(record(
                    ms,
                    TraceEvent::RaftApply {
                        server,
                        range: 3,
                        index: 7,
                        entry_term: 1,
                        hash: 0xbb,
                        key: Some(b("k")),
                        effect: ApplyEffect::Applied,
                    },
                ));
            }
        }
        trace.sort_by_key(|record| record.at);
        trace
    }

    /// How a history closed its abandoned operations, and how many it left pending:
    /// (closed by an apply, never proposed, applied as nothing, pending).
    fn fates(history: &History) -> (usize, usize, usize, usize) {
        (
            history.closed_by_apply,
            history.never_proposed,
            history.applied_as_nothing,
            history.pending(),
        )
    }

    /// A resend's proposal joins the operation its `ClientSend` names: the write's
    /// first proposal applied as nothing and its resend's applied at 40, and at 45 on
    /// a second replica, so the write returns at 40, and the read after it that saw
    /// it is linearizable.
    #[test]
    fn a_resends_proposal_closes_the_operation_its_send_names() {
        let history = History::from_trace(&resent_trace(0, Some(40), (100, 110), Some("a")));
        assert_eq!(history.ops.len(), 2, "{history:?}");
        assert_eq!(fates(&history), (1, 0, 0, 0), "{history:?}");
        assert_eq!(history.ops[0].ret, Some(at(40)), "{history:?}");
        check(&history).unwrap();
    }

    /// The pair: the same trace with the resend's `ClientSend` naming another
    /// operation. The write's only proposal applied as nothing, so it leaves the
    /// history, and the read saw a value nobody wrote. The two traces differ in that
    /// one `invoked` alone.
    #[test]
    fn a_resend_whose_send_names_another_operation_closes_nothing_of_this_one() {
        let history = History::from_trace(&resent_trace(1, Some(40), (100, 110), Some("a")));
        assert_eq!(fates(&history), (0, 0, 1, 0), "{history:?}");
        assert_eq!(history.ops.len(), 1, "{history:?}");
        assert!(check(&history).is_err(), "{history:?}");
    }

    /// One proposal applied as nothing and the other never applied: the write may
    /// still take effect, so it stays pending, and a read that saw it is
    /// linearizable. Gathered under its own `seq` alone, or left out where any one
    /// proposal applied as nothing, it would leave the history and the read would be
    /// a violation.
    #[test]
    fn an_operation_whose_resend_never_applied_stays_pending() {
        let history = History::from_trace(&resent_trace(0, None, (100, 110), Some("a")));
        assert_eq!(fates(&history), (0, 0, 0, 1), "{history:?}");
        check(&history).unwrap();
    }

    /// Every effect but `applied` closes nothing: the write's one proposal applied in
    /// its own range with each other effect, so the write did not take effect and
    /// leaves the history, and the later read that saw nothing is linearizable.
    /// `an_operations_proposal_is_closed_by_its_own_ranges_apply` is the same trace
    /// with `applied`, which closes it.
    #[test]
    fn an_operations_proposal_is_closed_only_by_an_apply_to_effect_applied() {
        // Every effect of `ApplyEffect` (trace.rs) but `applied`. The enum is
        // non-exhaustive, so no match here can say so: an effect added there is added
        // here.
        for effect in [
            ApplyEffect::OutOfSpan,
            ApplyEffect::Frozen,
            ApplyEffect::Took,
            ApplyEffect::Aborted,
            ApplyEffect::Refused,
            ApplyEffect::None,
        ] {
            let history = History::from_trace(&two_range_trace(2, effect));
            assert_eq!(fates(&history), (0, 0, 1, 0), "{effect:?}: {history:?}");
            assert_eq!(history.ops.len(), 1, "{effect:?}: {history:?}");
            check(&history).unwrap_or_else(|violation| panic!("{effect:?}: {violation}"));
        }
    }

    /// The write returns at the earliest apply to `applied` of any of its proposals
    /// on any replica, at 40 (SHARD.md §9): not at its first apply, the `out_of_span`
    /// one at 20, and not at a later apply to `applied`, its resend's entry on a
    /// second replica at 45 or a third proposal at 50. The client sent the resend's
    /// `seq` again to range 3's next leader, which proposed it a second time at
    /// (8, 2), and both entries applied. A read over [30, 35] that saw nothing is
    /// linearizable, the write taking effect after it.
    #[test]
    fn an_operation_returns_at_its_first_apply_to_effect_applied_not_its_first_apply() {
        let mut trace = resent_trace(0, Some(40), (30, 35), None);
        trace.extend([
            record(
                36,
                TraceEvent::ClientSend {
                    client: 1,
                    seq: 1,
                    range: 3,
                    generation: 1,
                    to: 3,
                    invoked: 0,
                },
            ),
            record(
                38,
                TraceEvent::RaftProposed {
                    server: 3,
                    range: 3,
                    client: 1,
                    seq: 1,
                    index: 8,
                    term: 2,
                },
            ),
            record(
                50,
                TraceEvent::RaftApply {
                    server: 3,
                    range: 3,
                    index: 8,
                    entry_term: 2,
                    hash: 0xbb,
                    key: Some(b("k")),
                    effect: ApplyEffect::Applied,
                },
            ),
        ]);
        trace.sort_by_key(|record| record.at);
        let history = History::from_trace(&trace);
        assert_eq!(fates(&history), (1, 0, 0, 0), "{history:?}");
        assert_eq!(history.ops[0].ret, Some(at(40)), "{history:?}");
        check(&history).unwrap();
    }

    /// `applied` is any client command executed within its span, whatever it wrote
    /// (SHARD.md §9): an abandoned compare-and-set applied there closes its operation
    /// at the apply with no result, even where its compare failed, and the model
    /// chooses the boolean. Nothing wrote `"x"`, so it did not swap: a later read that
    /// saw nothing is linearizable, and one that saw `"y"` is not. Its client traces
    /// no `ClientSend` and sends it under its `seq` 1, as the sharded sweep's bursts
    /// send theirs (D-131): a proposal no `ClientSend` names is its own `seq`'s
    /// operation's.
    #[test]
    fn a_compare_and_set_whose_compare_failed_still_closes_its_operation() {
        let trace = |seen: Option<&str>| {
            vec![
                record(
                    0,
                    TraceEvent::ClientInvoke {
                        client: 1,
                        seq: 1,
                        op: ClientOp::Cas {
                            key: b("k"),
                            expect: Some(b("x")),
                            value: b("y"),
                        },
                    },
                ),
                record(
                    10,
                    TraceEvent::RaftProposed {
                        server: 1,
                        range: 2,
                        client: 1,
                        seq: 1,
                        index: 5,
                        term: 2,
                    },
                ),
                record(
                    50,
                    TraceEvent::RaftApply {
                        server: 1,
                        range: 2,
                        index: 5,
                        entry_term: 2,
                        hash: 0xaa,
                        key: Some(b("k")),
                        effect: ApplyEffect::Applied,
                    },
                ),
                record(
                    100,
                    TraceEvent::ClientInvoke {
                        client: 2,
                        seq: 0,
                        op: ClientOp::Get { key: b("k") },
                    },
                ),
                record(
                    110,
                    TraceEvent::ClientReturn {
                        client: 2,
                        seq: 0,
                        result: ClientResult::Value(seen.map(b)),
                    },
                ),
            ]
        };
        let history = History::from_trace(&trace(None));
        assert_eq!(fates(&history), (1, 0, 0, 0), "{history:?}");
        assert_eq!(
            (history.ops[0].ret, history.ops[0].result.clone()),
            (Some(at(50)), None),
            "{history:?}"
        );
        check(&history).unwrap();
        let swapped = History::from_trace(&trace(Some("y")));
        assert!(
            check(&swapped).is_err(),
            "a compare-and-set whose compare failed was placed as a swap: {swapped:?}"
        );
    }

    #[test]
    fn keys_are_independent() {
        let mut other = put(3, 0, Some(1), "x");
        other.op = ClientOp::Put {
            key: b("other"),
            value: b("x"),
        };
        let h = history(vec![
            other,
            put(1, 2, Some(3), "a"),
            get(2, 4, 5, Some("a")),
        ]);
        let timelines = checked_changes(&h);
        assert_eq!(timelines.len(), 2);
    }
}

// ==== REV343 r2: reviewer's differential and timing harness, not part of the PR ====
#[cfg(test)]
mod rev343_diff {
    use super::*;
    use crate::lin_base;
    use ananke_raft::core::{Variant, Variants};
    use ananke_shard::range_variant::{RangeVariant, RangeVariants};
    use ananke_shard::variant::NodeVariants;
    use std::hint::black_box;
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::time::Duration;

    type Changes = BTreeMap<Bytes, Vec<(Instant, Option<Bytes>)>>;

    fn to_base(h: &History) -> lin_base::History {
        lin_base::History {
            ops: h
                .ops
                .iter()
                .map(|o| lin_base::Op {
                    process: o.process,
                    seq: o.seq,
                    call: o.call,
                    ret: o.ret,
                    op: o.op.clone(),
                    result: o.result.clone(),
                })
                .collect(),
            closed_by_apply: h.closed_by_apply,
            never_proposed: h.never_proposed,
            applied_as_nothing: h.applied_as_nothing,
        }
    }

    fn message(payload: Box<dyn std::any::Any + Send>) -> String {
        payload
            .downcast_ref::<String>()
            .cloned()
            .or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_owned()))
            .unwrap_or_else(|| "<no message>".to_owned())
    }

    /// What the two checkers said of one history.
    struct Row {
        seed: u64,
        ops: usize,
        completed: usize,
        closed: usize,
        keys: usize,
        head: String,
        base: String,
        changes_agree: bool,
        /// Placements at the very instant the operation returned.
        ties: usize,
        /// Best of three public head checks, in nanoseconds.
        ns: u128,
    }

    fn row(seed: u64, h: &History) -> Row {
        let b = to_base(h);
        let head = match catch_unwind(AssertUnwindSafe(|| check(h))) {
            Ok(Ok(())) => "OK".to_owned(),
            Ok(Err(v)) => format!("ERR {v} | {v:?}"),
            Err(p) => format!("PANIC {}", message(p)),
        };
        let mut changes = Changes::new();
        let _ = catch_unwind(AssertUnwindSafe(|| {
            check_with(h, |k, at, v| {
                changes.entry(k.clone()).or_default().push((at, v.clone()));
            })
        }));
        let (base, old) = match catch_unwind(AssertUnwindSafe(|| lin_base::check(&b))) {
            Ok(Ok(t)) => ("OK".to_owned(), Some(t)),
            Ok(Err(v)) => (format!("ERR {v} | {v:?}"), None),
            Err(p) => (format!("PANIC {}", message(p)), None),
        };
        let changes_agree = old.is_none_or(|t| {
            t.into_iter()
                .filter(|(_, v)| !v.is_empty())
                .collect::<Changes>()
                == changes
        });
        let mut by_key: BTreeMap<Bytes, Vec<&Op>> = BTreeMap::new();
        for op in &h.ops {
            by_key.entry(op.op.key().clone()).or_default().push(op);
        }
        let keys = by_key.len();
        let mut ties = 0;
        for (_, mut ops) in by_key {
            ops.sort_by_key(|op| op.call);
            if let Ok(order) = linearize(&ops) {
                let mut at = Instant::ZERO;
                for i in order {
                    at = at.max(ops[i].call);
                    ties += usize::from(ops[i].ret == Some(at));
                }
            }
        }
        let mut ns = u128::MAX;
        for _ in 0..3 {
            let t = std::time::Instant::now();
            let _ = black_box(catch_unwind(AssertUnwindSafe(|| check(black_box(h)).is_ok())));
            ns = ns.min(t.elapsed().as_nanos());
        }
        Row {
            seed,
            ops: h.ops.len(),
            completed: h.completed(),
            closed: h.closed_by_apply,
            keys,
            head,
            base,
            changes_agree,
            ties,
            ns,
        }
    }

    type Run = Box<dyn Fn(u64) -> History + Sync + Send>;

    fn range(v: &[RangeVariant]) -> RangeVariants {
        RangeVariants::of(v)
    }

    /// Every scenario whose verdict reads the history checker, with its seed count over `n`.
    fn scenarios() -> Vec<(&'static str, u64, Run)> {
        let node = |v: Variant| -> Run {
            Box::new(move |s| {
                crate::raft::run_on_the_node(
                    s,
                    Variants::from(v),
                    NodeVariants::correct(),
                    RangeVariants::correct(),
                )
                .history
            })
        };
        let raft = |v: Variant| -> Run { Box::new(move |s| crate::raft::run(s, v).history) };
        vec![
            ("raft Correct", 100, raft(Variant::Correct)),
            ("raft LeaseTrustsTheClock", 300, raft(Variant::LeaseTrustsTheClock)),
            ("raft ApplyBeforeCommit", 300, raft(Variant::ApplyBeforeCommit)),
            ("node Correct", 100, node(Variant::Correct)),
            ("node LeaseTrustsTheClock", 100, node(Variant::LeaseTrustsTheClock)),
            ("node ApplyBeforeCommit", 100, node(Variant::ApplyBeforeCommit)),
            (
                "membership one-group Correct",
                100,
                Box::new(|s| crate::membership::run(s, Variant::Correct).history),
            ),
            (
                "membership node Correct",
                100,
                Box::new(|s| {
                    crate::membership::run_on(crate::raft::Cluster::Node, s, Variant::Correct)
                        .history
                }),
            ),
            (
                "membership SingleMajority",
                100,
                Box::new(|s| {
                    crate::membership::run(s, Variant::SingleMajorityInJointConsensus).history
                }),
            ),
            (
                "quorum Open Correct",
                100,
                Box::new(|s| {
                    crate::quorum::run(s, Variant::Correct, crate::quorum::Half::Open).history
                }),
            ),
            (
                "quorum Blocked Correct",
                100,
                Box::new(|s| {
                    crate::quorum::run(s, Variant::Correct, crate::quorum::Half::Blocked).history
                }),
            ),
            (
                "quorum node Correct",
                100,
                Box::new(|s| {
                    crate::quorum::node_run(s, Variant::Correct, NodeVariants::correct()).history
                }),
            ),
            (
                "shard Correct",
                100,
                Box::new(|s| crate::shard::run(s).checked.history),
            ),
            (
                "shard ApplyIgnoresSpan to the end",
                100,
                Box::new(|s| {
                    crate::shard::run_to_the_end(
                        s,
                        Variants::default(),
                        NodeVariants::correct(),
                        range(&[RangeVariant::ApplyIgnoresSpan]),
                    )
                    .checked
                    .history
                }),
            ),
            (
                "shard TrustStaleDescriptor to the end",
                100,
                Box::new(|s| {
                    crate::shard::run_to_the_end(
                        s,
                        Variants::default(),
                        NodeVariants::correct(),
                        range(&[RangeVariant::TrustStaleDescriptor]),
                    )
                    .checked
                    .history
                }),
            ),
            (
                "split vote shape",
                100,
                Box::new(|s| {
                    History::from_trace(&crate::split::run(s, RangeVariants::correct()).records)
                }),
            ),
            (
                "split overlap shape",
                100,
                Box::new(|s| {
                    History::from_trace(
                        &crate::split::run_overlap(s, RangeVariants::correct()).records,
                    )
                }),
            ),
            (
                "split late copy Correct",
                100,
                Box::new(|s| {
                    History::from_trace(
                        &crate::split::run_late_copy(s, RangeVariants::correct()).records,
                    )
                }),
            ),
            (
                "split late copy Trust+Ignore",
                100,
                Box::new(|s| {
                    History::from_trace(
                        &crate::split::run_late_copy(
                            s,
                            range(&[
                                RangeVariant::TrustStaleDescriptor,
                                RangeVariant::ApplyIgnoresSpan,
                            ]),
                        )
                        .records,
                    )
                }),
            ),
            (
                "ranges Correct",
                100,
                Box::new(|s| {
                    crate::ranges::run(s, Variant::Correct, NodeVariants::correct())
                        .checked
                        .history
                }),
            ),
        ]
    }

    /// Head's public check against main's on every history the sweeps feed it.
    #[test]
    #[ignore = "reviewer"]
    fn r2_head_and_main_agree_on_every_sweeps_history() {
        let mut bad = 0;
        let mut heavy: Vec<(u128, String)> = Vec::new();
        for (name, n, run) in scenarios() {
            let t = std::time::Instant::now();
            let rows = crate::sweep(n, |seed| row(seed, &run(seed)));
            let count = |f: &dyn Fn(&Row) -> bool| rows.iter().filter(|r| f(r)).count();
            let differ: Vec<u64> = rows
                .iter()
                .filter(|r| r.head != r.base || !r.changes_agree)
                .map(|r| r.seed)
                .collect();
            let panics: Vec<&Row> = rows.iter().filter(|r| r.head.starts_with("PANIC")).collect();
            bad += differ.len() + panics.len();
            let top = rows.iter().max_by_key(|r| r.ns).unwrap();
            let most = rows.iter().max_by_key(|r| r.ops).unwrap();
            println!(
                "R2DIFF {name}: {n} seeds, {} histories OK, {} ERR ({} exhausted), {} PANIC; \
                 head differs from main on seeds {differ:?}; {} operations, {} completed of which \
                 {} closed by apply, at most {} keys; placements at a return instant {}; most \
                 operations seed {} ({}); slowest check seed {} ({} operations, {:.3} ms); {:.1} s",
                count(&|r| r.head == "OK"),
                count(&|r| r.head.starts_with("ERR")),
                count(&|r| r.head.contains("exhausted: true")),
                panics.len(),
                rows.iter().map(|r| r.ops).sum::<usize>(),
                rows.iter().map(|r| r.completed).sum::<usize>(),
                rows.iter().map(|r| r.closed).sum::<usize>(),
                rows.iter().map(|r| r.keys).max().unwrap(),
                rows.iter().map(|r| r.ties).sum::<usize>(),
                most.seed,
                most.ops,
                top.seed,
                top.ops,
                top.ns as f64 / 1e6,
                t.elapsed().as_secs_f64(),
            );
            for r in panics.iter().take(3) {
                println!("R2DIFF   panic seed {}: {}", r.seed, r.head);
            }
            for r in rows.iter().filter(|r| r.head != r.base).take(3) {
                println!("R2DIFF   differs seed {}: head {} main {}", r.seed, r.head, r.base);
            }
            heavy.extend(rows.iter().map(|r| (r.ns, format!("{name} seed {} ops {}", r.seed, r.ops))));
        }
        heavy.sort_by(|a, b| b.0.cmp(&a.0));
        for (ns, what) in heavy.iter().take(12) {
            println!("R2HEAVY {:.3} ms {what}", *ns as f64 / 1e6);
        }
        assert_eq!(bad, 0);
    }

    // ---- small random histories ----

    struct Mix(u64);
    impl Mix {
        fn next(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            z ^ (z >> 31)
        }
        fn below(&mut self, n: u64) -> u64 {
            self.next() % n
        }
    }

    fn ms(n: u64) -> Instant {
        Instant::ZERO + Duration::from_millis(n)
    }

    fn value(rng: &mut Mix) -> Bytes {
        Bytes::from_static([b"a", b"b"][rng.below(2) as usize])
    }

    fn maybe(rng: &mut Mix) -> Option<Bytes> {
        match rng.below(3) {
            0 => None,
            _ => Some(value(rng)),
        }
    }

    /// `n` operations on one key over a few milliseconds, so ties, zero-length intervals,
    /// overlaps, pending operations and operations closed with no result are all common.
    fn random_ops(rng: &mut Mix, n: usize, horizon: u64) -> Vec<Op> {
        let key = Bytes::from_static(b"k");
        let mut ops: Vec<Op> = (0..n as u64)
            .map(|process| {
                let call = rng.below(horizon);
                let (op, result) = match rng.below(6) {
                    0 | 1 => (
                        ClientOp::Put {
                            key: key.clone(),
                            value: value(rng),
                        },
                        ClientResult::Done,
                    ),
                    2 => (ClientOp::Delete { key: key.clone() }, ClientResult::Done),
                    3 | 4 => (
                        ClientOp::Get { key: key.clone() },
                        ClientResult::Value(maybe(rng)),
                    ),
                    _ => (
                        ClientOp::Cas {
                            key: key.clone(),
                            expect: maybe(rng),
                            value: value(rng),
                        },
                        ClientResult::Swapped(rng.below(2) == 0),
                    ),
                };
                let ret = ms(call + rng.below(4));
                let (ret, result) = match rng.below(10) {
                    0 | 1 => (None, None),
                    2 => (Some(ret), None),
                    _ => (Some(ret), Some(result)),
                };
                Op {
                    process,
                    seq: call,
                    call: ms(call),
                    ret,
                    op,
                    result,
                }
            })
            .collect();
        ops.sort_by_key(|op| op.call);
        ops
    }

    /// Head's public check against main's on random small histories.
    #[test]
    #[ignore = "reviewer"]
    fn r2_head_and_main_agree_on_random_histories() {
        let mut rng = Mix(343);
        let (mut ok, mut err, mut with_tie) = (0u64, 0u64, 0u64);
        for round in 0..600_000u64 {
            let n = 1 + rng.below(8) as usize;
            let ops = random_ops(&mut rng, n, 6);
            let h = History {
                ops,
                ..History::default()
            };
            let r = row(round, &h);
            assert!(!r.head.starts_with("PANIC"), "round {round}: {}\n{h:?}", r.head);
            assert_eq!(r.head, r.base, "round {round}: {h:?}");
            assert!(r.changes_agree, "round {round}: {h:?}");
            if r.head == "OK" {
                ok += 1;
                with_tie += u64::from(r.ties > 0);
            } else {
                err += 1;
            }
        }
        println!(
            "R2RANDOM 600000 histories: {ok} linearizable ({with_tie} with a placement at a \
             return instant), {err} not; head and main agree on every verdict, violation and \
             value change; no panic"
        );
    }

    /// D-199's sentence, written without `verify_order` or `apply`: every completed operation
    /// exactly once, a pending one at most once, nothing placed after an operation invoked
    /// later than it returned, and the register replays.
    fn valid(ops: &[&Op], order: &[usize]) -> bool {
        if order.iter().any(|&i| i >= ops.len()) {
            return false;
        }
        for (i, op) in ops.iter().enumerate() {
            let n = order.iter().filter(|&&j| j == i).count();
            if n > 1 || (op.ret.is_some() && n == 0) {
                return false;
            }
        }
        for p in 0..order.len() {
            for q in p..order.len() {
                let (earlier, later) = (ops[order[p]], ops[order[q]]);
                if later.ret.is_some_and(|ret| ret < earlier.call) {
                    return false;
                }
            }
        }
        let mut register: Option<Bytes> = None;
        for &i in order {
            let result = ops[i].result.as_ref();
            match &ops[i].op {
                ClientOp::Put { value, .. } => {
                    if !matches!(result, None | Some(ClientResult::Done)) {
                        return false;
                    }
                    register = Some(value.clone());
                }
                ClientOp::Delete { .. } => {
                    if !matches!(result, None | Some(ClientResult::Done)) {
                        return false;
                    }
                    register = None;
                }
                ClientOp::Get { .. } => match result {
                    None => {}
                    Some(ClientResult::Value(seen)) if *seen == register => {}
                    Some(_) => return false,
                },
                ClientOp::Cas { expect, value, .. } => {
                    let swaps = register == *expect;
                    match result {
                        None => {}
                        Some(ClientResult::Swapped(said)) if *said == swaps => {}
                        Some(_) => return false,
                    }
                    if swaps {
                        register = Some(value.clone());
                    }
                }
            }
        }
        true
    }

    /// `verify_order` accepts exactly the valid witnesses: over random operation sets, every
    /// sequence of positions (one out-of-range position included) up to one longer than the set.
    #[test]
    #[ignore = "reviewer"]
    fn r2_the_witness_check_is_exactly_its_definition() {
        let hook = std::panic::take_hook();
        std::panic::set_hook(Box::new(|_| {}));
        let mut rng = Mix(199);
        let key = Bytes::from_static(b"k");
        let (mut sequences, mut accepted, mut lenient, mut strict) = (0u64, 0u64, 0u64, 0u64);
        let mut unnamed = 0u64;
        let mut first = String::new();
        for (n, sets) in [(1usize, 400u64), (2, 1_500), (3, 1_500), (4, 250)] {
            for _ in 0..sets {
                let ops = random_ops(&mut rng, n, 4);
                let refs: Vec<&Op> = ops.iter().collect();
                let base = n + 1;
                for len in 0..=n + 1 {
                    for code in 0..base.pow(len as u32) {
                        let mut c = code;
                        let order: Vec<usize> = (0..len)
                            .map(|_| {
                                let d = c % base;
                                c /= base;
                                d
                            })
                            .collect();
                        sequences += 1;
                        let result = catch_unwind(AssertUnwindSafe(|| {
                            verify_order(&key, &refs, &order, &mut |_, _, _| {});
                        }));
                        let wanted = valid(&refs, &order);
                        accepted += u64::from(result.is_ok());
                        match (&result, wanted) {
                            (Ok(()), false) => {
                                lenient += 1;
                                if first.is_empty() {
                                    first = format!("accepted an invalid {order:?} of {ops:?}");
                                }
                            }
                            (Err(_), true) => {
                                strict += 1;
                                if first.is_empty() {
                                    first = format!("refused a valid {order:?} of {ops:?}");
                                }
                            }
                            _ => {}
                        }
                        if let Err(payload) = result {
                            let text = message(payload);
                            let named = text.contains("key b\"k\"")
                                && (text.contains("operation Op { process: ")
                                    || text.contains("unknown operation index"));
                            unnamed += u64::from(!named);
                        }
                    }
                }
            }
        }
        std::panic::set_hook(hook);
        println!(
            "R2EXACT {sequences} index sequences: {accepted} accepted; {lenient} invalid ones \
             accepted, {strict} valid ones refused, {unnamed} refusals that do not name the key \
             and operation {first}"
        );
        assert_eq!((lenient, strict, unnamed), (0, 0, 0));
    }

    /// Where a placement sits exactly at its operation's return, which a strict `<` would refuse:
    /// the shard sweep's stale-descriptor variant, and the correct sweep beside it.
    #[test]
    #[ignore = "reviewer"]
    fn r2_ties_on_the_shard_sweeps() {
        for (name, variants) in [
            ("TrustStaleDescriptor", range(&[RangeVariant::TrustStaleDescriptor])),
            ("Correct", RangeVariants::correct()),
        ] {
            let found = crate::sweep(100, |seed| {
                let h = crate::shard::run_to_the_end(
                    seed,
                    Variants::default(),
                    NodeVariants::correct(),
                    variants,
                )
                .checked
                .history;
                let mut by_key: BTreeMap<Bytes, Vec<&Op>> = BTreeMap::new();
                for op in &h.ops {
                    by_key.entry(op.op.key().clone()).or_default().push(op);
                }
                let zero = h.ops.iter().filter(|op| op.ret == Some(op.call)).count();
                let (mut n, mut pushed, mut first) = (0, 0, String::new());
                for (_, mut ops) in by_key {
                    ops.sort_by_key(|op| op.call);
                    if let Ok(order) = linearize(&ops) {
                        let mut at = Instant::ZERO;
                        for i in order {
                            at = at.max(ops[i].call);
                            if ops[i].ret == Some(at) {
                                n += 1;
                                pushed += usize::from(at > ops[i].call);
                                if first.is_empty() {
                                    first = format!("{:?}", ops[i]);
                                }
                            }
                        }
                    }
                }
                (n, pushed, zero, first)
            });
            let at: Vec<(usize, usize, usize, usize)> = found
                .iter()
                .enumerate()
                .filter(|(_, f)| f.0 > 0 || f.2 > 0)
                .map(|(seed, f)| (seed, f.0, f.1, f.2))
                .collect();
            println!(
                "R2TIES shard {name}: (seed, placements at a return, of them pushed there by an \
                 earlier operation, zero-length operations) {at:?}; first: {}",
                found.iter().map(|f| f.3.as_str()).find(|s| !s.is_empty()).unwrap_or("")
            );
        }
    }

    // ---- timing ----

    /// Head's check, main's check, and head's search and witness halves, on the heaviest
    /// histories, in one process and in alternation.
    #[test]
    #[ignore = "reviewer timing"]
    fn r2_time_head_against_main() {
        let picks = std::env::var("R2_PICKS").expect("R2_PICKS=name:seed,...");
        for pick in picks.split(',') {
            let (name, seed) = pick.split_once(':').unwrap();
            let seed: u64 = seed.parse().unwrap();
            let run = match name {
                "raft" => crate::raft::run(seed, Variant::Correct).history,
                "raft-lease" => crate::raft::run(seed, Variant::LeaseTrustsTheClock).history,
                "node" => {
                    crate::raft::run_on_the_node(
                        seed,
                        Variants::default(),
                        NodeVariants::correct(),
                        RangeVariants::correct(),
                    )
                    .history
                }
                "shard" => crate::shard::run(seed).checked.history,
                "ranges" => {
                    crate::ranges::run(seed, Variant::Correct, NodeVariants::correct())
                        .checked
                        .history
                }
                "membership" => crate::membership::run(seed, Variant::Correct).history,
                "membership-node" => {
                    crate::membership::run_on(crate::raft::Cluster::Node, seed, Variant::Correct)
                        .history
                }
                "quorum-open" => {
                    crate::quorum::run(seed, Variant::Correct, crate::quorum::Half::Open).history
                }
                "quorum-node" => {
                    crate::quorum::node_run(seed, Variant::Correct, NodeVariants::correct()).history
                }
                other => panic!("no scenario {other}"),
            };
            let base = to_base(&run);
            let mut by_key: BTreeMap<Bytes, Vec<&Op>> = BTreeMap::new();
            for op in &run.ops {
                by_key.entry(op.op.key().clone()).or_default().push(op);
            }
            for ops in by_key.values_mut() {
                ops.sort_by_key(|op| op.call);
            }
            // `check` stops at the first key with no linearization, and so do the halves.
            let mut orders: Vec<Vec<usize>> = Vec::new();
            let mut failing = 0;
            for ops in by_key.values() {
                match linearize(ops) {
                    Ok(order) => orders.push(order),
                    Err(_) => {
                        failing = 1;
                        break;
                    }
                }
            }
            let calls = 40u32;
            let (mut h, mut b, mut s, mut w) = (vec![], vec![], vec![], vec![]);
            let time = |f: &mut dyn FnMut()| {
                let t = std::time::Instant::now();
                for _ in 0..calls {
                    f();
                }
                t.elapsed().as_secs_f64() * 1e3 / f64::from(calls)
            };
            for round in 0..31 {
                let mut head = || {
                    black_box(check(black_box(&run)).is_ok());
                };
                let mut main = || {
                    black_box(lin_base::check(black_box(&base)).is_ok());
                };
                // Alternate which goes first, so drift in the machine's speed is shared.
                if round % 2 == 0 {
                    h.push(time(&mut head));
                    b.push(time(&mut main));
                } else {
                    b.push(time(&mut main));
                    h.push(time(&mut head));
                }
                s.push(time(&mut || {
                    for ops in by_key.values().take(orders.len() + failing) {
                        black_box(linearize(black_box(ops)).is_ok());
                    }
                }));
                w.push(time(&mut || {
                    for ((key, ops), order) in by_key.iter().zip(&orders) {
                        verify_order(key, black_box(ops), black_box(order), &mut |_, _, _| {});
                    }
                }));
            }
            let mut ratios: Vec<f64> = h.iter().zip(&b).map(|(h, b)| h / b).collect();
            for v in [&mut h, &mut b, &mut s, &mut w, &mut ratios] {
                v.sort_by(f64::total_cmp);
            }
            println!(
                "R2TIME {name}:{seed} ({}) ops {} keys {}: head median {:.4} ms [{:.4}, {:.4}], main \
                 median {:.4} ms [{:.4}, {:.4}], paired ratio median {:.4} [q1 {:.4}, q3 {:.4}]; \
                 head's search {:.4} ms, its witness check {:.5} ms ({:.2} %)",
                if failing == 1 { "a violation" } else { "linearizable" },
                run.ops.len(),
                by_key.len(),
                h[15],
                h[0],
                h[30],
                b[15],
                b[0],
                b[30],
                ratios[15],
                ratios[7],
                ratios[23],
                s[15],
                w[15],
                100.0 * w[15] / h[15],
            );
        }
    }
}
