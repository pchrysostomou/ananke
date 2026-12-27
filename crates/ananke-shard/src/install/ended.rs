//! An install that ends other replicas of its node (SHARD.md §6, Q27).
//!
//! A range L took in its right neighbour R while this node slept, and now a snapshot of L comes, or
//! of a range that L was split into since. Its span lies over the replica of R that the node still
//! holds. R has ended, which the snapshot's own descriptor proves ([`merge::replaced`]), so the
//! install takes that replica off the node in the same switch.
//!
//! The order is the one of a merge's apply (`ServerApplier::take_in`):
//!
//! 1. **The cores.** The `raft` task holds the core of each such replica before the install asks for
//!    any hold. The question goes to the core in its own queue ([`Local::InstallAsks`]), and the
//!    answer comes through the `apply` task, behind what that still owes the replica. The install does
//!    not stand still for it: an install of R can wait behind this one in the same queue, and has R's
//!    core until it has run. So the install is put aside (`Ending`) and taken up again when the
//!    answer comes. The cores are asked for one after the other, from left to right.
//! 2. **The holds,** from left to right as well: the range that is installed, then each that ends.
//! 3. **The rule again,** now that nobody else can change a replica that goes. The node's own L is read
//!    and not held, but one that is past the attempt never needs R again.
//! 4. **The marks** of the replicas go to *never*, and are durable before the switch. Nothing refuses
//!    the install after that. If the switch fails all the same, the marks say no more than is true.
//! 5. **The switch,** over the spans of both ([`over_the_ended`]), and in the step that follows it the
//!    tables and the trace.
//! 6. Each replica leaves as one does that a merge took in (`Task::taken_in`).
//!
//! An install that is refused lets every core go that it has: the word is said when [`Owed`] is
//! dropped.
// D-NNN

use ananke_env::RangeRemovedCause;

use super::*;
use crate::collection::NEVER;
use crate::merge::{self, Held, Rules};
use crate::server::{Local, Owed};

/// The cores that an install has of the replicas that it ends.
#[derive(Default)]
pub(super) struct Cores {
    held: Vec<Owed>,
    /// The range whose core was asked for last and is not on this node.
    none: Option<RangeId>,
}

impl Cores {
    /// The first of `ended` whose core is not held yet.
    pub(super) fn lacks(&self, ended: &[RangeDescriptor]) -> Option<RangeId> {
        let held = |range: RangeId| self.held.iter().any(|owed| owed.right() == range);
        ended.iter().map(|own| own.range).find(|own| !held(*own))
    }

    /// Whether the node has a replica of `range` and no core for it, at the last question. Its core
    /// can be on its way, and the snapshot comes again.
    pub(super) fn has_none(&self, range: RangeId) -> bool {
        self.none == Some(range)
    }
}

/// An install that is put aside until the core of a replica which it ends is held. Its stream stays
/// complete meanwhile (`Inbound::pending`).
pub(super) struct Ending {
    /// What the install onto a replica was handed, and nothing for one that makes a replica.
    pub(super) repair: Option<(Repair, Decision)>,
    pub(super) cores: Cores,
}

/// A replica that the install ends, once its mark is at *never*.
pub(super) struct Ended {
    descriptor: RangeDescriptor,
    incarnation: u64,
}

/// `spans`, those of an install that ends nobody, with the span of the snapshot `by` and with the
/// table and the whole span of each replica in `ended`: sorted and disjoint, as the engine asks. The
/// snapshot's span is wider than the replica's own where the range has taken another in since.
pub(super) fn over_the_ended(
    mut spans: Vec<KeyRange<Bytes>>,
    by: &RangeDescriptor,
    ended: &[Ended],
) -> Vec<KeyRange<Bytes>> {
    spans.push(by.start.clone()..by.end.clone());
    for Ended { descriptor, .. } in ended {
        spans.push(KeyPrefix::group(descriptor.range.get()).span());
        spans.push(descriptor.start.clone()..descriptor.end.clone());
    }
    spans.sort_by(|one, other| one.start.cmp(&other.start));
    let mut joined: Vec<KeyRange<Bytes>> = Vec::new();
    for span in spans {
        match joined.last_mut() {
            Some(last) if span.start < last.end => last.end = last.end.clone().max(span.end),
            _ => joined.push(span),
        }
    }
    joined
}

/// The spans that hold the installed range's keys and nothing else once the switch is made: `had`, the
/// one that the range had, the snapshot's, and the table and the whole span of each in `ended`. They can
/// overlap. This list is put together apart from [`over_the_ended`], so that a span that is missing there
/// is read all the same, and check 24 names what was left in it.
pub(super) fn read_behind(
    had: KeyRange<Bytes>,
    by: &RangeDescriptor,
    ended: &[Ended],
) -> Vec<KeyRange<Bytes>> {
    let wider = by.start < had.start || had.end < by.end;
    let mut spans = vec![had];
    spans.extend(wider.then(|| by.start.clone()..by.end.clone()));
    for Ended { descriptor, .. } in ended {
        spans.push(descriptor.start.clone()..descriptor.end.clone());
        spans.push(KeyPrefix::group(descriptor.range.get()).span());
    }
    spans
}

impl<E: Environment> Task<E> {
    /// What the overlap rule says of a stream of `range` that carries `streamed`, and the replicas
    /// that its install ends, from left to right. `makes` is for an install into a placeholder.
    pub(super) fn asked(
        &self,
        range: RangeId,
        streamed: Option<&RangeDescriptor>,
        makes: bool,
    ) -> (Admission, Vec<RangeDescriptor>) {
        let table = lock(&self.descriptors).clone();
        let marks = makes.then_some(&self.marks);
        let admitted = admission(range, streamed, &table, marks, self.range_variants);
        let made = makes && table.contains_key(&range);
        let (Admission::Overlaps, false, Some(streamed)) = (admitted, made, streamed) else {
            return (admitted, Vec::new());
        };
        if !self.knows_ends() {
            return (admitted, Vec::new());
        }
        let mut held = self.held_in(table);
        held.sort_by(|one, other| one.descriptor.start.cmp(&other.descriptor.start));
        let Ok(ended) = merge::replaced(streamed, &held, Rules::ALL) else {
            return (admitted, Vec::new());
        };
        let own = held.into_iter().map(|held| held.descriptor);
        let ended = own.filter(|own| ended.contains(&own.range)).collect();
        (Admission::Install, ended)
    }

    /// Whether another range's descriptor can prove to this node that a range has ended. The install asks
    /// here, and the deletion on a collector's second proof. [`RangeVariant::EndedRangeStandsInTheWay`]
    /// takes none.
    pub(super) fn knows_ends(&self) -> bool {
        let variant = RangeVariant::EndedRangeStandsInTheWay;
        !self.range_variants.contains(variant)
    }

    /// Every replica that this node has, as the rules of a merge ask for them.
    ///
    /// The table is read first and then how far each replica has applied, while the `apply` task raises
    /// that before it changes the table. So one question can find L at the first entry of an attempt and
    /// not merging yet, and say that nobody needs R. It is asked again before R goes: by an install with
    /// R's core in hand, which comes behind that apply, and by a collector behind its mark.
    pub(super) fn holds(&self) -> Vec<Held> {
        let table = lock(&self.descriptors).clone();
        self.held_in(table)
    }

    fn held_in(&self, table: BTreeMap<RangeId, RangeDescriptor>) -> Vec<Held> {
        let applied = |own: RangeId| lock(&self.stores).get(&own).map_or(0, |own| own.applied());
        let held = table.into_values().map(|descriptor| Held {
            applied: applied(descriptor.range),
            initialised: true,
            descriptor,
        });
        held.collect()
    }

    /// Puts the install of `range` aside and asks for the core of `right`.
    pub(super) fn wait_for_core(
        &mut self,
        range: RangeId,
        asker: Asker,
        install: Box<Install>,
        ending: Ending,
        right: RangeId,
    ) {
        let from = asker.id;
        self.receiving.entry((range, from)).or_default().pending = Some((install, asker.sender));
        self.ending.insert((range, from), ending);
        self.local.push(Local::InstallAsks { right, range, from });
    }

    /// The answer for the core of `right`: it is held, or this node has none. The install that asked
    /// goes on. Where it has gone, the core is let go again.
    pub(super) async fn core_came(
        &mut self,
        right: RangeId,
        range: RangeId,
        from: ServerId,
        held: bool,
    ) {
        let owed = held.then(|| Owed::new(&self.local, right));
        let Some(Ending { repair, mut cores }) = self.ending.remove(&(range, from)) else {
            return;
        };
        cores.none = (!held).then_some(right);
        cores.held.extend(owed);
        let began = self.env.clock().now();
        if let Some((repair, held)) = repair {
            self.install_onto(range, from, repair, held, cores).await;
        } else {
            let inbound = self.receiving.get_mut(&(range, from));
            let Some((install, sender)) = inbound.and_then(|inbound| inbound.pending.take()) else {
                return;
            };
            let asker = Asker { id: from, sender };
            self.make_replica(range, asker, *install, cores).await;
        }
        self.installed_since(began);
    }

    /// Holds each of `ended`, with the hold of `by` in hand. The range of `by` begins left of them,
    /// or where the first of them begins. Then nobody but this install takes both.
    pub(super) async fn hold_ended(
        &self,
        by: &RangeDescriptor,
        ended: &[RangeDescriptor],
    ) -> Vec<Inside> {
        let mut holds = Vec::new();
        for own in ended {
            if by.start != own.start {
                SwitchOrSplit::left_first(&by.start, &own.start);
            }
            holds.push(self.switching.enter(&self.env, own.range).await);
        }
        holds
    }

    /// Raises the mark of each of `ended` to *never*, durably. `None` where one could not be written.
    pub(super) async fn mark_ended(&self, ended: Vec<RangeDescriptor>) -> Option<Vec<Ended>> {
        let mut marked = Vec::new();
        for descriptor in ended {
            let range = descriptor.range;
            let store = lock(&self.stores).get(&range).cloned()?;
            let mark = Mark {
                excluded_at: NEVER,
                term: store.term(),
                vote: store.vote(),
            };
            let raised = self
                .marks
                .raise(&self.env, &self.base_dir, range, mark, self.range_variants)
                .await;
            raised.ok()?;
            let incarnation = store.incarnation();
            marked.push(Ended {
                descriptor,
                incarnation,
            });
        }
        Some(marked)
    }

    /// The switch is durable: the table has `by` from here on and none of `ended`, under one lock, so
    /// that no request finds a key in neither or in both. The trace says that each has gone, and who
    /// waits for one is told of `by` when its core goes. Nothing here awaits. What the table held of
    /// the range of `by` until now is returned.
    pub(super) fn leaves(&self, by: &RangeDescriptor, ended: &[Ended]) -> Option<RangeDescriptor> {
        let before = {
            let mut table = lock(&self.descriptors);
            for own in ended {
                table.remove(&own.descriptor.range);
            }
            table.insert(by.range, by.clone())
        };
        for own in ended {
            let range = own.descriptor.range;
            self.env.trace(TraceEvent::RangeRemoved {
                range: range.get(),
                generation: own.descriptor.generation,
                incarnation: own.incarnation,
                cause: RangeRemovedCause::Replaced,
                kept: None,
            });
            let waited_for = lock(&self.replicas).get(&range).cloned();
            if let Some(replica) = waited_for {
                lock(&replica).replaced_by(by, &own.descriptor);
            }
            leave_the_tables(
                range,
                &self.stores,
                &self.descriptors,
                &self.applied,
                &self.placeholders,
                &self.switching.open,
            );
        }
        before
    }

    /// The install is over: what this task keeps of each of `ended` goes, and then its core. A core
    /// that was held for nothing is let go.
    pub(super) async fn let_go(&mut self, cores: Cores, ended: &[Ended]) {
        for owed in cores.held {
            let right = owed.right();
            if ended.iter().any(|own| own.descriptor.range == right) {
                self.taken_in(owed.taken_in()).await;
            }
        }
    }
}
