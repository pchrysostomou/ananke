//! The fence of a merge (SHARD.md §3), read from the trace. A range that has taken its neighbour in
//! refuses a write that names it at a generation from before that merge, and no other write for that
//! reason.
//!
//! No record says which generation an entry names. The fold puts it together from three records:
//!
//! - [`TraceEvent::ClientSend`]: the generations that a client named to the range under one number.
//! - [`TraceEvent::RaftProposed`]: the entry that a leader made of a request, and how far that leader
//!   had come. One that has not applied the merge yet leaves the generation out, and its entry is
//!   refused behind the merge also where the client knew of it.
//! - [`TraceEvent::RangeDescriptor`]: a merge. A range that was merging ends further right, at one
//!   generation above both. It is read there and not from [`TraceEvent::RangeMerged`], since a crash
//!   can leave that record out, and the next start states the descriptor.
//!
//! So a rule speaks only where these leave no doubt: a write whose client named the range on both sides
//! of the merge under one number can be in the log as either.
// D-267

use ananke_env::sim::TraceRecord;
use ananke_env::{ApplyEffect, RangeState, TraceEvent};
use ananke_raft::steps::Map;
use bytes::Bytes;

/// The three rules. Each keeps its own first violation (D-191).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum FenceClause {
    /// A write is refused as from before a merge only where one has given the range keys below it.
    NeedsAMerge,
    /// The write that is refused so is from before the last such merge, or its leader had not
    /// applied that merge when it proposed the entry.
    FromBefore,
    /// A write from before the merge takes no effect behind it.
    TakesNoEffect,
}

/// What a replica showed of its range at one applied index.
#[derive(Clone, Debug)]
struct Shown {
    end: Bytes,
    generation: u64,
    /// The right range's generation, where this one is merging.
    merging: Option<u64>,
}

/// The entry that a leader made of a client's request.
#[derive(Clone, Copy, Debug)]
struct Proposed {
    client: u64,
    seq: u64,
    /// The applied index of the last descriptor that the leader had shown.
    shown: u64,
}

/// The three rules as one fold.
#[derive(Clone, Debug, Default)]
pub struct Fence {
    /// The descriptors of each range, by applied index.
    shown: Map<u64, Map<u64, Shown>>,
    /// The generation that each merge gave its left range, by that range and the applied index at which
    /// the trace first shows it.
    merged: Map<u64, Map<u64, u64>>,
    /// The applied index of the last descriptor that a server showed, by (server, range).
    own: Map<(u64, u64), u64>,
    /// The lowest and the highest generation that a client has named, by (client, number, range).
    named: Map<(u64, u64, u64), (u64, u64)>,
    /// By range, index and term.
    proposed: Map<(u64, u64, u64), Proposed>,
    refused: usize,
    first: Option<String>,
    broken: Map<FenceClause, String>,
}

impl Fence {
    /// Folds one record.
    pub fn push(&mut self, record: &TraceRecord) {
        match &record.event {
            TraceEvent::RangeDescriptor {
                range,
                applied,
                end,
                generation,
                state,
                ..
            } => {
                let shown = Shown {
                    end: end.clone(),
                    generation: *generation,
                    merging: match state {
                        RangeState::Merging {
                            right_generation, ..
                        } => Some(*right_generation),
                        _ => None,
                    },
                };
                let node = record.node.map(|node| u64::from(node.get()));
                self.describe(node, (*range, *applied), shown);
            }
            TraceEvent::ClientSend {
                client,
                seq,
                range,
                generation,
                ..
            } => {
                let named = (self.named)
                    .entry((*client, *seq, *range))
                    .or_insert((*generation, *generation));
                *named = (named.0.min(*generation), named.1.max(*generation));
            }
            TraceEvent::RaftProposed {
                server,
                range,
                client,
                seq,
                index,
                term,
            } => {
                let proposed = Proposed {
                    client: *client,
                    seq: *seq,
                    shown: self.own.get(&(*server, *range)).copied().unwrap_or(0),
                };
                self.proposed.insert((*range, *index, *term), proposed);
            }
            TraceEvent::RaftApply {
                server,
                range,
                index,
                entry_term,
                key: Some(_),
                effect: effect @ (ApplyEffect::Applied | ApplyEffect::Fenced),
                ..
            } => self.apply(*server, (*range, *index, *entry_term), *effect),
            _ => {}
        }
    }

    /// A merge is the one change that moves a range's end to the right.
    fn describe(&mut self, node: Option<u64>, (range, applied): (u64, u64), held: Shown) {
        let shown = self.shown.entry(range).or_default();
        if let Some((_, below)) = shown.range(..applied).next_back()
            && let Some(right) = below.merging
            && held.end > below.end
            && held.generation > below.generation
        {
            // The generation that the range shows: its clients name that one, and its servers compare
            // with it. But a crash can take the merge's own record, and a later one can show more. The
            // merge's is one above both ranges then (SHARD.md §6), which is the smaller of the two.
            // Whether a merge gave the right one is check 18's question.
            // D-NNN
            let gave = held.generation.min(below.generation.max(right) + 1);
            (self.merged.entry(range).or_default())
                .entry(applied)
                .or_insert(gave);
        }
        shown.entry(applied).or_insert(held);
        if let Some(node) = node {
            self.own.insert((node, range), applied);
        }
    }

    fn apply(&mut self, server: u64, place: (u64, u64, u64), effect: ApplyEffect) {
        let (range, index, _) = place;
        let merge = (self.merged.get(&range))
            .and_then(|merged| merged.range(..index).next_back())
            .map(|(at, gave)| (*at, *gave));
        let fenced = effect == ApplyEffect::Fenced;
        self.refused += usize::from(fenced);
        let Some((at, gave)) = merge else {
            if fenced {
                self.fail(
                    FenceClause::NeedsAMerge,
                    format!(
                        "server {server} refused index {index} of range {range} as from before a \
                         merge, and none has given the range keys below it (SHARD.md §3)"
                    ),
                );
            }
            return;
        };
        let Some(entry) = self.proposed.get(&place).copied() else {
            return;
        };
        let Proposed { client, seq, .. } = entry;
        let Some((low, high)) = self.named.get(&(client, seq, range)).copied() else {
            return;
        };
        let what = |does: &str| {
            format!(
                "server {server} {does} index {index} of range {range}, client {client}'s request \
                 {seq}, which names generations {low} to {high}. The merge at index {at} gave the \
                 range generation {gave} (SHARD.md §3)"
            )
        };
        if fenced && entry.shown >= at && low >= gave {
            self.fail(
                FenceClause::FromBefore,
                what("refused as from before a merge"),
            );
        }
        if !fenced && high < gave {
            self.fail(FenceClause::TakesNoEffect, what("gave an effect to"));
        }
    }

    fn fail(&mut self, clause: FenceClause, what: String) {
        self.first.get_or_insert_with(|| what.clone());
        self.broken.entry(clause).or_insert(what);
    }

    /// How many applies the trace shows as refused by the fence.
    #[must_use]
    pub const fn refused(&self) -> usize {
        self.refused
    }

    /// Whether every write kept the three rules.
    ///
    /// # Errors
    ///
    /// The violation that the records show first, in words naming it.
    pub fn verdict(&self) -> Result<(), String> {
        self.first.clone().map_or(Ok(()), Err)
    }

    /// The first violation of one rule, whatever the others found before it.
    ///
    /// # Errors
    ///
    /// The violation, in words naming it.
    pub fn verdict_of(&self, clause: FenceClause) -> Result<(), String> {
        self.broken.get(&clause).cloned().map_or(Ok(()), Err)
    }
}

/// The fold over `records` from the first: what a fold that was fed them in pieces must equal
/// (D-046).
#[must_use]
pub fn fence(records: &[TraceRecord]) -> Fence {
    let mut fence = Fence::default();
    for record in records {
        fence.push(record);
    }
    fence
}

#[cfg(test)]
mod tests {
    use FenceClause::{FromBefore, NeedsAMerge, TakesNoEffect};
    use ananke_env::{Instant, NodeId};

    use super::*;

    /// The range that takes its neighbour in, that neighbour, and the client's number.
    const LEFT: u64 = 1;
    const RIGHT: u64 = 2;
    const SEQ: u64 = 7;
    /// The left range merges from index 4 on and has the other's keys from index 6 on.
    const MERGE: u64 = 6;
    /// The generations before the merge are 3 and 5, so this is the one that it gives.
    const GAVE: u64 = 6;

    fn record(node: u32, event: TraceEvent) -> TraceRecord {
        TraceRecord {
            at: Instant::from_nanos(0),
            decided: Instant::from_nanos(0),
            node: Some(NodeId::new(node)),
            event,
        }
    }

    fn descriptor(
        node: u32,
        (range, applied): (u64, u64),
        end: &'static [u8],
        (generation, state): (u64, RangeState),
    ) -> TraceRecord {
        record(
            node,
            TraceEvent::RangeDescriptor {
                range,
                index: applied,
                applied,
                start: Bytes::from_static(b"a"),
                end: Bytes::from_static(end),
                generation,
                voters: vec![1, 2, 3],
                state,
            },
        )
    }

    fn merging(node: u32) -> TraceRecord {
        let state = RangeState::Merging {
            right: RIGHT,
            right_generation: GAVE - 1,
            begun: 4,
        };
        descriptor(node, (LEFT, 4), b"k", (3, state))
    }

    /// The node's replica takes the other range in, and says so by its descriptor alone.
    fn grown(node: u32) -> TraceRecord {
        descriptor(node, (LEFT, MERGE), b"z", (GAVE, RangeState::Live))
    }

    fn sends(range: u64, generation: u64) -> TraceRecord {
        record(
            9,
            TraceEvent::ClientSend {
                client: 1,
                seq: SEQ,
                range,
                generation,
                to: 1,
                invoked: SEQ,
            },
        )
    }

    /// Server 1 leads and makes the entry of the client's request.
    fn proposes(range: u64, index: u64) -> TraceRecord {
        record(
            1,
            TraceEvent::RaftProposed {
                server: 1,
                range,
                client: 1,
                seq: SEQ,
                index,
                term: 2,
            },
        )
    }

    fn applies(node: u32, (range, index): (u64, u64), effect: ApplyEffect) -> TraceRecord {
        record(
            node,
            TraceEvent::RaftApply {
                server: u64::from(node),
                range,
                index,
                entry_term: 2,
                hash: index,
                key: Some(Bytes::from_static(b"m")),
                effect,
            },
        )
    }

    fn broken(records: &[TraceRecord]) -> Vec<FenceClause> {
        let fence = fence(records);
        let clauses = [NeedsAMerge, FromBefore, TakesNoEffect];
        let broken: Vec<_> = (clauses.into_iter())
            .filter(|clause| fence.verdict_of(*clause).is_err())
            .collect();
        assert_eq!(fence.verdict().is_err(), !broken.is_empty());
        broken
    }

    const FENCED: ApplyEffect = ApplyEffect::Fenced;
    const APPLIED: ApplyEffect = ApplyEffect::Applied;

    /// The left range refuses an entry as from before a merge that its replica has applied below it. No
    /// other merge will do: none, one that stands behind the entry, the other range's.
    #[test]
    fn a_write_is_fenced_only_behind_a_merge_of_its_range() {
        let merged = [merging(1), grown(1)];
        let refused = |range, index| applies(1, (range, index), FENCED);
        assert_eq!(broken(&[refused(LEFT, 7)]), [NeedsAMerge]);
        assert_eq!(broken(&[merging(1), refused(LEFT, 5)]), [NeedsAMerge]);
        for (range, index, fault) in [
            (LEFT, MERGE + 1, false),
            (LEFT, MERGE, true),
            (LEFT, MERGE - 1, true),
            // A range that a split makes later is a new one, and has taken nothing in.
            (RIGHT + 1, MERGE + 1, true),
        ] {
            let records = [&merged[..], &[refused(range, index)]].concat();
            let expected: &[FenceClause] = if fault { &[NeedsAMerge] } else { &[] };
            assert_eq!(broken(&records), expected, "range {range}, index {index}");
        }
        assert_eq!(fence(&[refused(LEFT, 7), refused(LEFT, 8)]).refused(), 2);
    }

    /// The first record of a merge can be missing: its server crashed between the batch and the
    /// trace. The next start states the descriptor. A split, a move and a merge that ends in an abort
    /// are none.
    #[test]
    fn a_merge_is_read_from_the_descriptor_that_it_leaves() {
        let refused = applies(2, (LEFT, 9), FENCED);
        let live = |applied, end, generation| {
            descriptor(2, (LEFT, applied), end, (generation, RangeState::Live))
        };
        let restated = [merging(1), live(8, b"z", GAVE), refused.clone()];
        assert_eq!(broken(&restated), []);
        for other in [
            live(8, b"k", 3),
            live(8, b"k", 4),
            live(8, b"c", 4),
            live(8, b"z", 3),
        ] {
            assert_eq!(broken(&[merging(1), other, refused.clone()]), [NeedsAMerge]);
        }
        let never = [live(4, b"k", 3), live(8, b"z", GAVE), refused];
        assert_eq!(broken(&never), [NeedsAMerge], "the range was not merging");
    }

    /// A leader that has applied the merge names the client's generation in the entry, so an entry of
    /// its that names the merge's own or a later one is refused for nothing. The leader that lags leaves
    /// it out, and the client that went on under one number can have named either side.
    #[test]
    fn a_write_from_after_a_merge_is_fenced_only_where_its_leader_lagged() {
        let cases: [(&[u64], bool, bool); 5] = [
            (&[GAVE], false, true),
            (&[GAVE + 1], false, true),
            (&[GAVE - 1], false, false),
            (&[GAVE - 1, GAVE], false, false),
            (&[GAVE], true, false),
        ];
        for (generations, lags, fault) in cases {
            let merge = [merging(1), grown(if lags { 2 } else { 1 })];
            let sends = generations.iter().map(|named| sends(LEFT, *named));
            let entry = [proposes(LEFT, 7), applies(2, (LEFT, 7), FENCED)];
            let records: Vec<_> = (merge.into_iter()).chain(sends).chain(entry).collect();
            let expected: &[FenceClause] = if fault { &[FromBefore] } else { &[] };
            assert_eq!(broken(&records), expected, "{generations:?}, lags: {lags}");
        }
    }

    /// What the fence is for. The client named the range before a split took the key away, and its late
    /// copy comes behind the merge. It takes no effect, whoever proposed it. In front of the merge it
    /// does, and so does a write that names the merge's generation.
    #[test]
    fn a_write_from_before_a_merge_takes_no_effect_behind_it() {
        for (generation, index, fault) in [
            (1, MERGE + 1, true),
            (GAVE - 1, MERGE + 1, true),
            (GAVE, MERGE + 1, false),
            (1, MERGE - 1, false),
        ] {
            for lags in [false, true] {
                let mut records = vec![sends(LEFT, generation), merging(1), merging(2), grown(2)];
                records.insert(if lags { 3 } else { 4 }, grown(1));
                records.insert(if lags { 3 } else { 5 }, proposes(LEFT, index));
                records.push(applies(2, (LEFT, index), APPLIED));
                let expected: &[FenceClause] = if fault { &[TakesNoEffect] } else { &[] };
                let what = format!("named at {generation}, index {index}, lags: {lags}");
                assert_eq!(broken(&records), expected, "{what}");
                // The same number at another range says nothing of this one.
                records[0] = sends(RIGHT, generation);
                assert_eq!(broken(&records), [], "{what}, elsewhere");
            }
        }
    }

    /// The range merges twice, and a client named it in between. Behind the second merge it is that one
    /// which judges the client's late copy: an effect is a fault, and a refusal is right.
    #[test]
    fn a_write_from_between_two_merges_is_judged_by_the_second() {
        let second = RangeState::Merging {
            right: RIGHT + 1,
            right_generation: GAVE - 1,
            begun: MERGE + 2,
        };
        for (effect, fault) in [(APPLIED, true), (FENCED, false)] {
            let records = [
                merging(1),
                grown(1),
                sends(LEFT, GAVE),
                descriptor(1, (LEFT, MERGE + 2), b"z", (GAVE, second.clone())),
                descriptor(1, (LEFT, MERGE + 4), b"zz", (GAVE + 1, RangeState::Live)),
                proposes(LEFT, MERGE + 5),
                applies(1, (LEFT, MERGE + 5), effect),
            ];
            let expected: &[FenceClause] = if fault { &[TakesNoEffect] } else { &[] };
            assert_eq!(broken(&records), expected, "{effect:?}");
        }
    }

    /// The merge's generation is the one that the range shows, also where the merge gave too low a one. Where
    /// the merge's own record is missing and a later change shows a higher one, it is one above both ranges.
    // D-NNN
    #[test]
    fn a_write_is_judged_by_the_generation_that_the_merged_range_shows() {
        for (shown, at, gave) in [
            (GAVE, MERGE, GAVE),
            (GAVE - 2, MERGE, GAVE - 2),
            (GAVE + 1, MERGE + 1, GAVE),
        ] {
            let merged = descriptor(1, (LEFT, at), b"z", (shown, RangeState::Live));
            for (named, effect, fault) in [
                (gave, APPLIED, None),
                (gave - 1, APPLIED, Some(TakesNoEffect)),
                (gave, FENCED, Some(FromBefore)),
                (gave - 1, FENCED, None),
            ] {
                let records = [
                    merging(1),
                    merged.clone(),
                    sends(LEFT, named),
                    proposes(LEFT, at + 1),
                    applies(1, (LEFT, at + 1), effect),
                ];
                let expected: Vec<FenceClause> = fault.into_iter().collect();
                let what = format!("shown at {shown}, named at {named}, {effect:?}");
                assert_eq!(broken(&records), expected, "{what}");
            }
        }
    }

    /// A write that no client of the history sent, and an entry without a key, are not judged by the
    /// generation.
    #[test]
    fn what_the_trace_does_not_name_is_not_judged() {
        let merge = [merging(1), grown(1)];
        let entry = [proposes(LEFT, 7), applies(1, (LEFT, 7), APPLIED)];
        assert_eq!(broken(&[&merge[..], &entry].concat()), []);
        let mut none = applies(1, (LEFT, 7), APPLIED);
        if let TraceEvent::RaftApply { key, .. } = &mut none.event {
            *key = None;
        }
        let sent = [sends(LEFT, 1), proposes(LEFT, 7), none];
        assert_eq!(broken(&[&merge[..], &sent].concat()), []);
    }
}
