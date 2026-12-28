//! **Shape (e) of SHARD.md §10: a new leader has the `Merge` of an attempt in its log and has not applied it.** It
//! proves the rule on when a coordinator may propose (§6, D-208). The coordinator leads the left range on node 3, and
//! node 2 leads the right one. Node 1 waits for three ticks, less than a shortest election timeout, and the
//! others for the ordinary time.
//!
//! Once the coordinator has proposed the `Merge` nothing goes from node 3 to node 2. Node 3 crashes as soon as the
//! entry is on its own disk and on node 1's: so it is committed, and no replica knows it. Node 1 alone can lead
//! the left range next. Node 3 is back at once, but nobody hears it. From its office on node 1 is heard by both and
//! hears from nobody: node 2 is blocked, and the network keeps on its way what node 3 answers. So nothing of
//! node 1's own term commits, and its wait passes its bound while it leads. Then node 3's answers arrive, all at once
//! and before node 1's check of the quorum ends its office, and it applies the `Merge`. Where a run frees the right
//! range early, they arrive once that has happened. Node 2 is heard again only after all that, since its word
//! would free the right range on node 1 too.
//!
//! A correct node proposes no end of the attempt in all that time. It does not even take the attempt up before it has
//! applied an entry of its own term (D-281). One that takes it up at once, as every leader did before, proposes
//! nothing either, and that is the rule on when it may. Without that rule it appends an abort above the `Merge`. The
//! checks at apply hold all the same, and the merge wins. If that node also frees the right range with its proposal,
//! both ranges have the right one's keys. With the rule in place it frees nothing, since it proposes nothing.
// D-271, D-281

use std::collections::BTreeSet;
use std::num::NonZeroU64;
use std::time::Duration;

use ananke_env::{MergeEnd, TraceEvent};
use ananke_shard::merge::Rule;
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_shard::server::ServerConfig;

use super::coordinated::{WAIT, leads};
use super::{FINE, LEFT, Pair, RIGHT, Report, SLICE};
use crate::ranges::fixture;
use crate::split::watch;

/// Node 1's wait. It is over at its fourth tick in office. Its requests go to the right range's leader then, whom its
/// own replica named at the first: two ticks later they turn to the next server, since nobody answers.
pub const SHORT: NonZeroU64 = NonZeroU64::new(3).unwrap();
/// How long node 1 hears from nobody at the least. Its first tick in office comes within 10 ms and its wait is over
/// 30 ms after that tick, so by then it is over, and nothing of node 1's term has committed. The check of the
/// quorum comes six ticks after the wait's end. The right range that a run frees early is free by then: that takes
/// three messages of at most 10 ms, the one that asks and two of its group, and what the disks need.
const HOLD: Duration = Duration::from_millis(50);
/// How long node 1 has for its apply of the `Merge` after that.
const TAKES: Duration = Duration::from_secs(1);

/// What a run left.
pub struct Unapplied {
    /// The run.
    pub run: Report,
    /// The attempt.
    pub begun: u64,
    /// The index of its `Merge`.
    pub merge: u64,
    /// The left range's next leader.
    pub next: u64,
    /// How many records the trace had when it took office.
    pub office: usize,
}

/// One run on nodes with `variants`, whose coordinators do without the rule `without`.
#[must_use]
pub fn unapplied(seed: u64, variants: RangeVariants, without: Option<Rule>) -> Unapplied {
    let mut pair = Pair::placed_as(seed, 3, |node| ServerConfig {
        merge_wait: Some(if node == 1 { SHORT } else { WAIT }),
        merge_without: without,
        range_variants: variants,
        ..fixture::config(node)
    });
    let [one, two, three] = pair.three();
    let from = pair.cluster.sim.trace_len();
    let begun = pair.asks();
    let merge = pair.finely(from, "the `Merge`", |record| match record.event {
        TraceEvent::RangeMergeProposed {
            begun: of,
            end: MergeEnd::Merge,
            index,
            ..
        } if of == begun => Some(index),
        _ => None,
    });
    pair.cluster.sim.block(three, two);
    let mut disks = BTreeSet::new();
    pair.finely(from, "the `Merge` on two disks", |record| {
        if let TraceEvent::RaftAppend {
            server,
            range: LEFT,
            index,
            ..
        } = record.event
            && index == merge
        {
            disks.insert(server);
        }
        (disks.len() == 2).then_some(())
    });
    // Back at once, since it has to answer node 1 as soon as it can be heard. Until node 1 leads it reaches nobody.
    pair.cluster.sim.crash(three);
    pair.cluster.sim.partition(&[one], &[three]);
    pair.start_again(3);
    let crashed = pair.cluster.sim.trace_len();
    let next = pair.finely(crashed, "the left range's next leader", |record| {
        leads(record, LEFT)
    });
    let office = pair.cluster.sim.trace_len();
    pair.cluster.sim.heal();
    pair.cluster.sim.block(two, one);
    let least = pair.cluster.sim.now() + HOLD;
    // With the rule in place nothing is to be waited for.
    let mut freed =
        without.is_none() || !variants.contains(RangeVariant::UnfreezeBeforeAbortCommitted);
    while !freed || pair.cluster.sim.now() < least {
        assert!(
            pair.cluster.sim.now() < least + TAKES,
            "seed {seed}: the right range was not freed"
        );
        let from = pair.cluster.sim.trace_len();
        pair.run_for(FINE);
        pair.cluster.sim.hold_frames(three, one);
        let new = pair.cluster.sim.trace_from(from);
        freed |= new
            .iter()
            .any(|record| matches!(record.event, TraceEvent::RangeUnfrozen { range: RIGHT, .. }));
    }
    let kept = pair.cluster.sim.release_frames(three, one);
    assert!(kept > 0, "seed {seed}: node 3 has not answered");
    // Whether it comes is for the test to say: nodes that have the right range free stand still below the entry.
    let _ = watch(&mut pair.cluster.sim, office, TAKES, SLICE, |record| {
        let merged =
            matches!(record.event, TraceEvent::RangeMerged { begun: of, .. } if of == begun);
        (merged && record.node == Some(one)).then_some(())
    });
    pair.cluster.sim.heal();
    pair.run_for(Duration::from_secs(1));
    Unapplied {
        run: pair.end(),
        begun,
        merge,
        next,
        office,
    }
}
