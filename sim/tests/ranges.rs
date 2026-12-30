//! The node scenario's sweep (SHARD.md §2, §4, §12's Stage B): three nodes, four
//! ranges on every node.
//!
//! What it is for is in `sim/ranges.rs`. What it asserts, at every tier:
//!
//! - the correct node passes every seed: checks 1 to 4 keyed by range, the history's
//!   closure keyed by `(range, index, term)`, the timer check and pre-vote's property
//!   per `(range, server)`, the checks about time asked of each range whose
//!   unimpaired replicas form a majority, the write bound per key — each write from
//!   its own call — and the recovery time per range from the heal (D-076), and that
//!   every payload a node sent a node is this node's batch frame and no frame of the
//!   one-group server's: the checks D-071 keyed, asked for the first time of a trace
//!   that has more than one range to be wrong about;
//! - the run reaches the shape those checks need: four replicas created at bootstrap
//!   on each of three nodes, every range electing and applying, and — read off the
//!   frames themselves, not off the scenario's own parameters — frames carrying
//!   messages of several ranges between two nodes;
//! - the node's own known-buggy variants are caught beside the correct node
//!   (CONTRIBUTING.md's pair rule), at the tier each one's measured rate supports (D-061).
//!
//! What the sweep cannot say is said by a directed scenario beside it
//! (`the_ranges_of_one_node_draw_their_own_election_timeouts`): one node alone, whose
//! four cores each campaign on an election timer of their own, which is what D-057's
//! per-range protocol stream is for.
//!
//! A placeholder whose node holds no route to its leader has its runs here too
//! (`ranges::placeholder`, SHARD.md §5, D-180), each with a pair that is seen to fail: its
//! rejection reaches the leader and teaches its node no address, a leader is told by it that
//! it can confirm no read, and a stream the node cannot answer takes no receive slot.
//!
//! So has a split that a node's log brings it after the right half, or a part of it, has come
//! (`ranges::held`, SHARD.md §5, D-214): the split leaves what is there as it is, and without
//! the rule it makes the right half over it, or removes its keys. And one that comes once the
//! right half has left the node again (`ranges::left`, D-211): it makes none.
//!
//! So has an install that meets the deletes of its range that still wait in its node's queue
//! (`ranges::queued`, SHARD.md §5, D-220): the snapshot's keys stay, and without the rule a late
//! delete takes them.
//!
//! So has a node whose receive slots are all taken by streams that nobody goes on with
//! (`ranges::slots`, RAFT.md §1, D-238): the next range gets one of them, and without the rule it
//! stays out.

use std::collections::{BTreeMap, BTreeSet};

use ananke_env::TraceEvent;
use ananke_env::sim::TraceRecord;
use ananke_raft::core::Variants;
use ananke_raft::invariants::{IncomingJudged, no_vote_after_a_loss};
use ananke_shard::invariants::{self, Judged};
use ananke_shard::range::RangeId;
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_shard::variant::{NodeVariant, NodeVariants};
use ananke_sim::ranges::addresses::{self, Outage, Restarted, TheTwo};
use ananke_sim::ranges::held::{self, Beside, Case, Found};
use ananke_sim::ranges::lags;
use ananke_sim::ranges::left::{self, Back};
use ananke_sim::ranges::placeholder::{self, Arm, Third, Traffic};
use ananke_sim::ranges::queued;
use ananke_sim::ranges::slots::{self, Fate};
use ananke_sim::ranges::two_lost;
use ananke_sim::ranges::waits::{self, End};
use ananke_sim::ranges::ways::{self, Case as Way};
use ananke_sim::switch::SwitchWaits;
use ananke_sim::{
    VariantOutcome, assert_decided, lease, raft_checks, ranges, seeds, sweep, tally, traced,
    verdict, write_trace,
};

/// The correct node, on the seeds this tier runs.
fn correct(seed: u64) -> ranges::Report {
    ranges::run(seed, Variants::default(), NodeVariants::correct())
}

#[test]
fn a_node_holds_four_ranges_from_its_configuration_and_every_one_of_them_runs() {
    let report = correct(1);
    report.check().expect("the correct node passes seed 1");
    // D-096: the two system ranges are created at bootstrap beside the four.
    assert_eq!(
        report.bootstrap_creations(),
        (ranges::NODES * ranges::HOSTED) as usize,
        "three nodes times six ranges of `RangeCreated {{ cause: bootstrap }}`"
    );
    let leaders = report.leaders_by_range();
    let applies = report.applies_by_range();
    for range in ranges::FIRST_RANGE..ranges::FIRST_RANGE + ranges::RANGES {
        assert!(
            leaders.get(&range).copied().unwrap_or(0) > 0,
            "range {range} never elected a leader: {leaders:?}"
        );
        assert!(
            applies.get(&range).copied().unwrap_or(0) > 0,
            "range {range} applied nothing: {applies:?}"
        );
    }
    // The run's end is the run's (D-102). The report this scenario is checked
    // as carries `Schedule::none()`, whose total is zero, and until D-102 the liveness
    // readings took the end from it: every run of this scenario ended at the origin by
    // that reading and a write pending at the end was never excused here. This
    // scenario waits on nothing, so where it stopped is its own schedule's total.
    assert_eq!(
        report.checked.ended,
        ananke_env::Instant::default() + report.schedule.total(),
        "the node scenario's run carries where it stopped"
    );
    assert!(
        report
            .records()
            .last()
            .is_some_and(|r| r.at <= report.checked.ended)
    );
}

#[test]
fn every_seed_passes_on_the_correct_node() {
    let seeds = seeds();
    let mut creations = 0usize;
    let mut leaders: BTreeMap<u64, usize> = BTreeMap::new();
    let mut applies: BTreeMap<u64, usize> = BTreeMap::new();
    let mut records = 0usize;
    let mut per_range_per_second = 0.0f64;
    let mut busiest_range_per_second = 0.0f64;
    let mut multi_range_frames = 0usize;
    // D-216: how often the checks that can have nothing to judge had something.
    let judged = std::sync::Mutex::new(Judged::default());
    let results = sweep(seeds, |seed| {
        let report = correct(seed);
        let had = invariants::judged(report.records());
        *tally(&judged) += had;
        // D-215: no replica votes while a lease can count on its promise. No clock drifts here.
        let outcome = report
            .check()
            .and_then(|()| lease::promises_kept(seed, report.records(), &[]));
        if outcome.is_err() {
            write_trace(&format!("ranges-{seed}"), &report.checked.jsonl());
        }
        (
            outcome,
            (
                report.bootstrap_creations(),
                report.leaders_by_range(),
                report.applies_by_range(),
                report.records().len(),
                (
                    report.records_per_second_per_range(),
                    report.busiest_range_records_per_second(),
                ),
                (
                    report.worst_write_after_heal(true),
                    report.worst_write_after_heal(false),
                ),
                (
                    report.worst_range_recovery(true),
                    report.frames_of_several_ranges(),
                ),
            ),
        )
    });
    let mut worst = std::time::Duration::ZERO;
    let mut worst_anywhere = std::time::Duration::ZERO;
    let mut worst_recovery = std::time::Duration::ZERO;
    for (_, (created, by_leader, by_apply, len, rate, write, range_wide)) in &results {
        let (rate, busiest) = rate;
        let (took, anywhere) = write;
        let (recovery, several) = range_wide;
        if let Some(took) = took {
            worst = worst.max(*took);
        }
        if let Some(took) = anywhere {
            worst_anywhere = worst_anywhere.max(*took);
        }
        if let Some(took) = recovery {
            worst_recovery = worst_recovery.max(*took);
        }
        creations += created;
        for (range, count) in by_leader {
            *leaders.entry(*range).or_default() += count;
        }
        for (range, count) in by_apply {
            *applies.entry(*range).or_default() += count;
        }
        records += len;
        per_range_per_second = per_range_per_second.max(*rate);
        busiest_range_per_second = busiest_range_per_second.max(*busiest);
        multi_range_frames += several;
    }
    let bound = ranges::Report::write_bound();
    println!("ranges: {}", judged.into_inner().unwrap());
    println!(
        "ranges: {seeds} seeds, {creations} bootstrap creations, leaders by range {leaders:?}, \
         applies by range {applies:?}, {records} records in all, at most \
         {per_range_per_second:.0} trace records per virtual second per range and \
         {busiest_range_per_second:.0} of the busiest range's own; {multi_range_frames} peer \
         frames carried messages of more than one range; the slowest post-heal write to a key \
         of a live range took {worst:?} from its own call of the {bound:?} bound on a \
         run the bound is asked of, a margin of {:?}, and {worst_anywhere:?} on any run; the \
         worst live range took {worst_recovery:?} after the heal to complete a write, a margin \
         of {:?}",
        bound.saturating_sub(worst),
        bound.saturating_sub(worst_recovery)
    );
    // The shape the keyed checks need, on every seed: six ranges on every node, the
    // two system ranges included (D-096), each electing and applying.
    // Asserted at every tier, since it is what says the sweep can tell a keyed check
    // from a wrongly keyed one at all.
    assert_eq!(
        creations,
        seeds as usize * (ranges::NODES * ranges::HOSTED) as usize
    );
    for range in ranges::FIRST_RANGE..ranges::FIRST_RANGE + ranges::RANGES {
        assert!(leaders.contains_key(&range), "range {range} never led");
        assert!(applies.contains_key(&range), "range {range} never applied");
    }
    // The other half of that shape, read off the frames themselves: a frame between
    // two nodes carries messages of several ranges, which is what four ranges to a
    // node is the parameter for (SHARD.md §12). The figure was measured before it
    // was asserted (D-061): 1 103 898 such frames over a thousand seeds, about
    // 1 104 a seed, and 107 934 over a hundred — against a floor of a hundred a
    // seed here.
    assert!(
        multi_range_frames >= 100 * seeds as usize,
        "{multi_range_frames} frames of several ranges over {seeds} seeds is too few to say a \
         frame between two nodes carries several ranges"
    );
    let verdicts: Vec<Result<(), String>> =
        results.into_iter().map(|(verdict, _)| verdict).collect();
    verdict(&verdicts).expect("the correct node passes every seed");
}

/// The pair rule (CONTRIBUTING.md): a known-buggy node beside the correct one, caught by
/// the same check. `StepWhilePersisting` steps a core while its own persist is
/// outstanding, which is the one thing Q41's round exists to prevent.
#[test]
fn a_node_that_steps_a_core_while_its_persist_is_outstanding_is_caught() {
    let seeds = seeds();
    let results = sweep(seeds, |seed| {
        let report = ranges::run(
            seed,
            Variants::default(),
            NodeVariants::of(&[NodeVariant::StepWhilePersisting]),
        );
        VariantOutcome::reported(report.check())
    });
    let caught = results
        .iter()
        .filter(|outcome| outcome.violation().is_some())
        .count();
    let rate = caught as f64 * 100.0 / seeds as f64;
    println!("ranges: StepWhilePersisting caught on {caught}/{seeds} seeds ({rate:.1}%)");
    // D-061: the rate is measured before it is asserted, and the assertion is made
    // at the tier the rate supports. The figure this bound is set from is in the
    // node's entry.
    assert!(
        caught > 0,
        "the variant that steps a core while its persist is outstanding was caught on no seed"
    );
}

#[test]
fn every_frame_between_two_nodes_may_carry_several_ranges() {
    // Four ranges on a node is the parameter this scenario fixes so that a frame
    // between two nodes carries messages of several ranges each way (SHARD.md §12).
    // What says it happened is the frames: each one decoded, and counted by how many
    // messages and how many distinct ranges it carried. Counting the ranges the
    // *run* names would restate the scenario's own shape — `RANGES` is four, and
    // `bootstrap_creations` and `applies_by_range` assert it twice over — and would
    // be green on a node whose every frame carried exactly one message.
    let report = correct(3);
    let (messages, ranges_per) = report.frames_carried();
    let frames: usize = messages.values().sum();
    println!(
        "ranges: seed 3 sent {frames} peer frames, messages per frame {messages:?}, ranges per \
         frame {ranges_per:?}"
    );
    let several = report.frames_of_several_ranges();
    assert!(
        several >= 100,
        "{several} of {frames} frames carried more than one range: {ranges_per:?}"
    );
    assert!(
        ranges_per.keys().any(|carried| *carried >= 3),
        "no frame carried three ranges at once: {ranges_per:?}"
    );
    assert!(
        messages.keys().any(|carried| *carried > 1),
        "no frame carried more than one message: {messages:?}"
    );
    // And the two histograms are of two different things, which is the whole claim:
    // every assertion above is satisfied by a node that batched four messages of
    // *one* range, if "ranges per frame" is really the message count under another
    // name. D-076's review folded the ranges per frame as `decoded.messages.len()`
    // and watched nothing fail. On this seed the two differ in every bucket —
    // messages {1: 2604, 2: 928, 3: 23} against ranges {1: 2681, 2: 852, 3: 22} —
    // because a frame carrying two messages of one range counts once in each
    // histogram and in different places.
    assert_ne!(
        messages, ranges_per,
        "the ranges a frame carried are counted as the messages it carried: {messages:?}"
    );
}

#[test]
fn a_seed_replays_to_the_same_trace() {
    // The node's schedule is the simulator's: one engine, one socket and four cores
    // on one ticker, with the persists of a round resolved in the order the
    // scheduling stream draws (D-073). Two runs of one seed must still be the same
    // run, records and all (SPEC.md §1.6).
    let first = correct(2);
    let second = correct(2);
    assert_eq!(first.records().len(), second.records().len());
    for (a, b) in first.records().iter().zip(second.records()) {
        assert_eq!(a.at, b.at);
        assert_eq!(a.event, b.event);
    }
}

#[test]
fn no_batch_frame_of_the_node_parses_as_a_frame_of_the_one_group_server() {
    // The two codecs' first bytes collide: a batch frame's version is 1 and
    // `ananke-raft`'s tag 1 is a pre-vote. A payload is read as a one-group frame
    // when it parses as one and as a batch frame otherwise (`raft::messages_of`),
    // which keeps every one-group scenario's replay exactly as it was — and is
    // sound only while no batch frame parses as a one-group frame. Over a run of
    // this scenario, none does: a pre-vote is exactly 33 bytes, `Frame::decode`
    // refuses trailing bytes, and the smallest batch frame is 34.
    //
    // The direction itself is pinned on **every seed of every tier**, because
    // `ranges::Report::frames_are_this_nodes` is one of `check`'s own steps (it was
    // this one seed's until the review of D-076 found the claim wider than the
    // check). What is left here is the argument written down beside a run of it,
    // and the count that says the run had frames to say it of.
    let report = correct(4);
    report
        .frames_are_this_nodes()
        .expect("every payload is this node's batch frame and no one-group frame");
    let mut payloads = 0usize;
    for record in report.records() {
        if let TraceEvent::MessageSent { payload, .. } = &record.event {
            // A client's packet is neither: it carries its range in the envelope
            // this slice added, and is told from a frame by its first byte.
            if ananke_shard::is_ranged(payload.bytes()) {
                continue;
            }
            payloads += 1;
            assert!(
                ananke_raft::message::Frame::decode(payload.bytes().clone()).is_err(),
                "a batch frame parses as a one-group frame: {payload:?}"
            );
            assert!(
                ananke_shard::decode(payload.bytes()).is_ok(),
                "a frame this node sent is not a batch frame: {payload:?}"
            );
        }
    }
    assert!(
        payloads > 100,
        "{payloads} payloads is too few to say anything"
    );
    // The pair (CONTRIBUTING.md), both ways round, because the check has two
    // clauses and D-076's review deleted the second one and watched every test in
    // the tree stay green: a payload that *is* a one-group frame is caught, and a
    // payload that is neither codec's is caught too.
    let seed = report.seed;
    let variants = report.variants;
    let node_variants = report.node_variants;
    let schedule = report.schedule.clone();
    let policy = report.checked.policy;
    let header = report.checked.run.clone();
    let last_heal = report.checked.last_heal;
    let ended = report.checked.ended;
    let isolations = report.checked.isolations.clone();
    let of_run = report.checked.ranges.clone();
    let with_payload = |payload: bytes::Bytes| {
        let mut records = report.records().to_vec();
        let put = records
            .iter_mut()
            .find_map(|record| match &mut record.event {
                TraceEvent::MessageSent { payload: sent, .. }
                    if !ananke_shard::is_ranged(sent.bytes()) =>
                {
                    *sent = payload.clone().into();
                    Some(())
                }
                _ => None,
            });
        assert!(put.is_some(), "the run sent a peer frame to forge");
        ranges::Report {
            seed,
            variants,
            node_variants,
            schedule: schedule.clone(),
            checked: ananke_sim::raft::Report::over_a_run(ananke_sim::raft::Run {
                seed,
                variants,
                policy,
                header: header.clone(),
                records: records.into(),
                last_heal,
                ended,
                isolations: isolations.clone(),
                history: Default::default(),
                clients: Default::default(),
                ranges: of_run.clone(),
                key_range: ranges::range_of_key,
                stopped: None,
            }),
        }
    };
    let prevote = ananke_raft::message::Frame {
        from: ananke_raft::ServerId(1),
        message: ananke_raft::message::Message::PreVote {
            term: 1,
            last_index: 0,
            last_term: 0,
        },
    }
    .encode();
    assert!(
        ananke_raft::message::Frame::decode(prevote.clone()).is_ok(),
        "the forged payload is a one-group frame"
    );
    let violation = with_payload(prevote)
        .frames_are_this_nodes()
        .expect_err("a one-group frame among the node's own is not caught");
    assert!(
        violation.contains("parses as a frame of the one-group server"),
        "the violation names what it found: {violation}"
    );
    // The other clause: a payload of neither codec — a batch frame's version byte
    // with nothing behind it — which is what a node sending something this scenario
    // cannot read would look like.
    let garbled = bytes::Bytes::from_static(b"\x01\x00\x00");
    assert!(
        !ananke_shard::is_ranged(&garbled),
        "the forged payload is no client packet"
    );
    assert!(
        ananke_raft::message::Frame::decode(garbled.clone()).is_err(),
        "the forged payload is no one-group frame either"
    );
    let violation = with_payload(garbled)
        .frames_are_this_nodes()
        .expect_err("a payload of neither codec is not caught");
    assert!(
        violation.contains("is no batch frame"),
        "the violation names what it found: {violation}"
    );
}

#[test]
fn a_ranges_replicas_are_created_with_one_descriptor_and_created_once() {
    // Check 7's first step, which D-071 (item 11) said the stage emitting
    // `RangeCreated` owes: checks 2 and 4 take a creation's floor on sight, so
    // something must hold the creations themselves to account. Here is the pair: the
    // correct node's creations agree, and a trace forged against each of the four
    // things the check claims is caught, naming it.
    //
    // Four, because D-076's review deleted three of them one at a time — the
    // `cause` clause, the "created twice" clause, and the generation and voters out
    // of the descriptor compared — and the sweep and this test stayed green on all
    // three: one forged floor pinned the floor comparison and nothing else.
    let report = correct(5);
    report
        .creations_agree()
        .expect("the correct node's creations agree");
    let seed = report.seed;
    let variants = report.variants;
    let node_variants = report.node_variants;
    let schedule = report.schedule.clone();
    let policy = report.checked.policy;
    let header = report.checked.run.clone();
    let last_heal = report.checked.last_heal;
    let ended = report.checked.ended;
    let isolations = report.checked.isolations.clone();
    let of_run = report.checked.ranges.clone();
    let over = |records: Vec<ananke_env::sim::TraceRecord>| ranges::Report {
        seed,
        variants,
        node_variants,
        schedule: schedule.clone(),
        checked: ananke_sim::raft::Report::over_a_run(ananke_sim::raft::Run {
            seed,
            variants,
            policy,
            header: header.clone(),
            records: records.into(),
            last_heal,
            ended,
            isolations: isolations.clone(),
            history: Default::default(),
            clients: Default::default(),
            ranges: of_run.clone(),
            key_range: ranges::range_of_key,
            stopped: None,
        }),
    };
    // A creation whose floor disagrees with the replicas beside it.
    let mut records = report.records().to_vec();
    let forged = records
        .iter_mut()
        .find_map(|record| match &mut record.event {
            TraceEvent::RangeCreated { floor_index, .. } => {
                *floor_index = 9;
                Some(())
            }
            _ => None,
        });
    assert!(forged.is_some(), "the run traced no creation to forge");
    let violation = over(records)
        .creations_agree()
        .expect_err("a forged floor disagrees with the replicas beside it");
    assert!(
        violation.contains("was created with"),
        "the violation names the descriptors: {violation}"
    );
    // A creation whose generation and voters disagree: the rest of the descriptor
    // check 7 compares, which a check that compared the span and the floor alone
    // would pass.
    let mut records = report.records().to_vec();
    let forged = records
        .iter_mut()
        .find_map(|record| match &mut record.event {
            TraceEvent::RangeCreated {
                generation, voters, ..
            } => {
                *generation += 1;
                voters.push(99);
                Some(())
            }
            _ => None,
        });
    assert!(forged.is_some(), "the run traced no creation to forge");
    let violation = over(records)
        .creations_agree()
        .expect_err("a forged generation and voters disagree with the replicas beside it");
    assert!(
        violation.contains("was created with"),
        "the violation names the descriptors: {violation}"
    );
    // A creation by something other than the bootstrap this scenario runs: a split's
    // or an install's, which this node has no path to and which check 7's later
    // steps — the ones the stage producing them owes — are what would hold to
    // account.
    let mut records = report.records().to_vec();
    let forged = records
        .iter_mut()
        .find_map(|record| match &mut record.event {
            TraceEvent::RangeCreated { cause, .. } => {
                *cause = ananke_env::RangeCause::Split;
                Some(())
            }
            _ => None,
        });
    assert!(forged.is_some(), "the run traced no creation to forge");
    let violation = over(records)
        .creations_agree()
        .expect_err("a creation this scenario has no path to is caught");
    assert!(
        violation.contains("was created by Split"),
        "the violation names the cause: {violation}"
    );
    // One replica created twice: a node that re-bootstrapped a range it already
    // held, instead of restating it from its store.
    let mut records = report.records().to_vec();
    let again = records
        .iter()
        .find(|record| matches!(record.event, TraceEvent::RangeCreated { .. }))
        .cloned()
        .expect("the run traced a creation to repeat");
    records.push(again);
    let violation = over(records)
        .creations_agree()
        .expect_err("a replica created twice is caught");
    assert!(
        violation.contains("twice"),
        "the violation says which replica was created twice: {violation}"
    );
}

#[test]
fn the_ranges_of_one_node_draw_their_own_election_timeouts() {
    // D-057 keyed the protocol stream by range and this node is its first caller
    // ever (`server.rs`, `Environment::range_rng`): each core is seeded from
    // `n{id}/r{range}/protocol`, so two ranges of one node draw different election
    // timeouts and four ranges do not campaign in lockstep.
    //
    // The sweep cannot say so — three live nodes reset each other's timers, and a
    // range whose leader is elsewhere never campaigns at all — so this is the
    // directed scenario D-061 asks for in place of a lower bar: one node alone, its
    // two fellow voters configured and never started, where the only thing that
    // moves an election timer is the timer.
    //
    // The pair is the plausible bug it is built against: a node seeded once, whose
    // four cores share a seed. Their timeouts are then equal, they campaign on the
    // same tick of the same ticker, and all four first pre-votes fall at one
    // instant — which is what this check reads.
    //
    // The figures were measured before they were asserted (D-061): over seeds 1 to
    // 4 the node's four ranges first campaigned at 4, 3, 3 and 4 distinct instants
    // — two ranges of one node draw the same election timeout now and then, since a
    // timeout is a whole number of ticks — and a node seeded once gives 1 on every
    // seed. So each seed is asked for more than one instant, and the set of seeds
    // for at least one seed where all four differ.
    let mut all_four = 0usize;
    for seed in 1..=4 {
        let records = ranges::alone(seed, std::time::Duration::from_millis(600));
        let first = ranges::first_campaigns(&records);
        // D-096: a bootstrap node hosts ranges 0 and 1 beside its four.
        assert_eq!(
            first.len(),
            ranges::HOSTED as usize,
            "seed {seed}: only {:?} of the node's six ranges campaigned",
            first.keys().collect::<Vec<_>>()
        );
        let at: BTreeSet<_> = first.values().copied().collect();
        println!(
            "ranges: seed {seed} first campaigned per range at {first:?} — {} distinct instants",
            at.len()
        );
        assert!(
            at.len() > 1,
            "seed {seed}: the node's six ranges all campaigned at {at:?}, which is what a node \
             whose cores share one seed looks like"
        );
        // The figure measured above is the four user ranges', and stays theirs: the
        // system ranges' draws are two more, read beside them (D-096).
        let user_at: BTreeSet<_> = first
            .iter()
            .filter(|(range, _)| !RangeId(**range).is_system())
            .map(|(_, at)| *at)
            .collect();
        all_four += usize::from(user_at.len() == ranges::RANGES as usize);
    }
    assert!(
        all_four > 0,
        "no seed gave the node's four ranges four election timeouts of their own"
    );
}

/// What every run of a server that lost its store is asked, to the end of the run: checks 1 to 4
/// and the commit majority, that no store is told twice that its loss is settled, and that the
/// server gives no vote and leads nothing afterwards. The node of these runs is alone, so nothing
/// is committed, and what they can show is a replica that votes or leads.
// D-212
fn sound(records: &[TraceRecord]) {
    raft_checks(records, ranges::NODES, Variants::default()).expect("checks 1 to 4");
    no_vote_after_a_loss(traced(records)).expect("no vote after the loss");
}

/// Q15's whole-node refusal and its re-seed, on the node that has real range
/// membership (SHARD.md §11, storage 8; §12's "A loss in the shared engine").
///
/// A loss in the shared engine is not one range's: the node owns one engine (Q2), so
/// the refusal is the node's and every replica on it goes down with it. The node then
/// rebuilds into a *fresh* engine in a new directory beside the refused one, which
/// stays marked lost and quiesced (D-041), and each replica's durable refused mark is
/// written into the new engine before that replica serves anything (D-035, D-042).
///
/// Directed and not a sweep because the thing under test happens once, at a start; the
/// rate rule (D-061) asks a tier of a *sweep's* assertion, and there is no sweep here
/// to measure one on. What the sweep beside it cannot reach at all is the refusal
/// itself: the node scenario raises no disk fault that loses a store.
///
/// The three variants this catches are each a mutation a single-range world could not
/// see. With one range on a node, refusing only that range *is* refusing the node, and
/// a per-range incarnation stream is the node's generator drawn once.
// PROPOSED(D-077): Q15's whole-node refusal, and the re-seed per replica.
#[test]
fn a_loss_in_the_shared_engine_refuses_the_whole_node_and_reseeds_beside_it() {
    let for_ = std::time::Duration::from_millis(600);
    // D-096: the two system ranges go down with the node too.
    let every_range: BTreeSet<u64> = [ranges::ROOT_RANGE, ranges::META_RANGE]
        .into_iter()
        .chain((0..ranges::RANGES).map(|i| ranges::FIRST_RANGE + i))
        .collect();

    let (records, dirs) =
        ranges::refused_whole_dirs(1, for_, NodeVariants::correct(), RangeVariants::correct());
    sound(&records);
    let read = ranges::refusal(&records);

    // The node is refused once, as a node, and every replica it holds is refused with
    // it — all four, not the one whose store open failed.
    assert_eq!(read.refusals, 1, "one refusal, the node's");
    assert_eq!(
        read.replicas_refused, every_range,
        "a loss in the shared engine refuses every replica on the node"
    );

    // The re-seed makes ranges 0 and 1 alone, each with its durable refused mark in the new
    // engine, and neither traced anything of its own before its mark was durable. A user range
    // comes back by an install (D-225), and this node is alone, so it has none here.
    let made = BTreeSet::from([ranges::ROOT_RANGE, ranges::META_RANGE]);
    assert_eq!(
        read.marked, made,
        "the refused mark of every replica that the re-seed makes is durable"
    );
    assert_eq!(
        read.served_before_the_mark,
        BTreeSet::new(),
        "no replica speaks before its refused mark is durable"
    );
    // What the check above cannot yet say, asserted as an absence with its reason
    // rather than left as a silent green (CONTRIBUTING.md). §12's exit criterion (c) orders
    // two things — the mark, then the replica's first answer — and on the correct node
    // this scenario has only the first: a re-seeded replica is quarantined and takes
    // part in nothing until its install (RAFT.md §3), and there is no install here to
    // give it, so it never sends a frame at all. `served_before_the_mark` is therefore
    // empty on the correct node because there is no answer to be early, not because an
    // answer was late enough; the variant beside it is what shows the set can fill.
    // The day the node's snapshot wiring gives a re-seeded replica something to answer,
    // this assertion fails, and the pair can be upgraded to the ordering (c) names.
    assert_eq!(
        read.answered_after_the_mark,
        BTreeSet::new(),
        "a re-seeded replica answers nothing at all until its install: {read:?}"
    );
    assert!(
        read.failures.is_empty(),
        "the re-seeded node carries on rather than stopping: {:?}",
        read.failures
    );

    // A re-seeded replica is not a bootstrap: its `RangeCreated` is its install's,
    // with `cause: snapshot`, and the install is the node's snapshot wiring, which no
    // slice has built yet.
    assert_eq!(
        read.bootstrapped,
        BTreeSet::new(),
        "a re-seeded replica is created by its install, not at bootstrap"
    );

    // The incarnation is per replica, drawn from the node's generator, never the
    // first incarnation a fresh store opens at (Q26, D-042).
    assert_eq!(
        read.incarnations.keys().copied().collect::<BTreeSet<u64>>(),
        made,
        "every replica that the re-seed makes restates an incarnation of its own, and no user \
         range has a replica"
    );
    assert!(
        read.incarnations.values().all(|&i| i > 1),
        "no re-seeded replica keeps a fresh store's incarnation 1: {:?}",
        read.incarnations
    );
    let distinct: BTreeSet<u64> = read.incarnations.values().copied().collect();
    assert_eq!(
        distinct.len(),
        read.incarnations.len(),
        "the incarnations are drawn per replica, not once for the node: {:?}",
        read.incarnations
    );

    // D-041: the refused directory is still there, still marked lost, and the node
    // rebuilt beside it rather than in it.
    assert_eq!(
        dirs.get("node"),
        Some(&true),
        "the refused directory stays marked lost: {dirs:?}"
    );
    assert_eq!(
        dirs.get("node-g1"),
        Some(&false),
        "the re-seed built the generation beside it: {dirs:?}"
    );

    // D-225: the re-seed that makes the user ranges too is seen by both clauses.
    let makes_all = ranges::refusal(&ranges::refused_whole(
        1,
        for_,
        NodeVariants::of(&[NodeVariant::ReseedMakesUserRanges]),
        RangeVariants::correct(),
    ));
    assert_eq!(makes_all.marked, every_range);
    assert_eq!(
        makes_all
            .incarnations
            .keys()
            .copied()
            .collect::<BTreeSet<u64>>(),
        every_range
    );

    // The pair rule, each variant beside the correct node above. Each says what the
    // variant's run *did*, not merely that it differed from the correct one: a run
    // that fell over before it reached the re-seed differs from the correct one too,
    // and a check that only asks for a difference cannot tell the two apart.
    let one_range = ranges::refusal(&ranges::refused_whole(
        1,
        for_,
        NodeVariants::of(&[NodeVariant::RefuseOneRangeOnly]),
        RangeVariants::correct(),
    ));
    // The store that opens first is range 0's since D-096, so that is the one
    // range the variant refuses.
    assert_eq!(
        one_range.replicas_refused,
        BTreeSet::from([ranges::ROOT_RANGE]),
        "RefuseOneRangeOnly refuses the one range whose store open failed and no other, \
         leaving the node's five other replicas unrefused over an engine that lost state"
    );

    let (refused_in_place, in_place) = ranges::refused_whole_dirs(
        1,
        for_,
        NodeVariants::of(&[NodeVariant::ReseedIntoRefusedDir]),
        RangeVariants::correct(),
    );
    let in_place_read = ranges::refusal(&refused_in_place);
    assert_eq!(
        in_place.get("node-g1"),
        None,
        "ReseedIntoRefusedDir builds no directory beside the refused one: {in_place:?}"
    );
    // ...because it built *in* the refused one, whose marker says lost, so the fresh
    // engine's own open is refused and the node stops there. Without this the check
    // above would pass on a run that never reached the re-seed at all.
    assert_eq!(
        in_place.get("node"),
        Some(&true),
        "and the refused directory is the one it tried: {in_place:?}"
    );
    assert!(
        in_place_read
            .failures
            .iter()
            .any(|reason| reason.contains("the re-seed's fresh engine")),
        "ReseedIntoRefusedDir reaches the re-seed and is refused by its own marker: {:?}",
        in_place_read.failures
    );

    let unmarked = ranges::refusal(&ranges::refused_whole(
        1,
        for_,
        NodeVariants::of(&[NodeVariant::ServeBeforeRefusedMark]),
        RangeVariants::correct(),
    ));
    assert_eq!(
        unmarked.marked,
        BTreeSet::new(),
        "ServeBeforeRefusedMark writes no refused mark at all"
    );
    assert_ne!(
        unmarked.served_before_the_mark,
        BTreeSet::new(),
        "and its replicas answer without one: {unmarked:?}"
    );
    assert!(
        unmarked.incarnations.values().any(|&i| i == 1),
        "a replica that never marked keeps a fresh store's incarnation: {:?}",
        unmarked.incarnations
    );

    // The range layer's instrument for a replica's incarnation at its creation, in the
    // range layer's set since PROPOSED D-108, which moved it out of the node's set
    // and measured the move: this run's incarnations and trace unchanged.
    // PROPOSED(D-108)
    // D-225: on the correct node for the two ranges that the re-seed makes, and beside the
    // re-seed that makes the user ranges too for all six, as before.
    let all = NodeVariants::of(&[NodeVariant::ReseedMakesUserRanges]);
    for (node, by_the_node, ranges_made) in [
        (NodeVariants::correct(), &read, &made),
        (all, &makes_all, &every_range),
    ] {
        let per_range = ranges::refusal(&ranges::refused_whole(
            1,
            for_,
            node,
            RangeVariants::of(&[RangeVariant::IncarnationPerRangeStream]),
        ));
        // Every replica still restates an incarnation — the variant is a different draw,
        // not a missing one — and every one of them is a different number from the node
        // generator's. Asserting only that the two maps differ would pass on a run that
        // traced no incarnation at all.
        assert_eq!(
            per_range
                .incarnations
                .keys()
                .copied()
                .collect::<BTreeSet<u64>>(),
            *ranges_made,
            "IncarnationPerRangeStream still gives every replica an incarnation: {:?}",
            per_range.incarnations
        );
        for range in ranges_made {
            assert_ne!(
                per_range.incarnations.get(range),
                by_the_node.incarnations.get(range),
                "IncarnationPerRangeStream draws range {range}'s number from its range's \
             stream and not from the node's: {:?} against {:?}",
                per_range.incarnations,
                by_the_node.incarnations
            );
        }
    }
}

/// The survivors' campaign ticks as offsets from the lowest one's, in range order.
///
/// Dropping a range takes a store open and a bootstrap creation out of the node's
/// start, which moves the whole node a fraction of a tick and can carry every one of
/// its campaigns over a tick boundary together (seed 4 below: all three survivors one
/// tick earlier, every gap between them the same). The offsets are what the seeds
/// themselves decide, and the shift is what the start decides.
fn offsets(ticks: &BTreeMap<u64, u64>) -> Vec<i64> {
    let base = ticks.values().next().copied().unwrap_or(0);
    ticks
        .values()
        .map(|tick| i64::try_from(*tick).expect("small") - i64::try_from(base).expect("small"))
        .collect()
}

#[test]
fn each_range_draws_its_election_timer_from_its_own_stream() {
    // What `Environment::range_rng` buys is not that the four timeouts differ — four
    // draws off one stream differ too, which is why
    // `the_ranges_of_one_node_draw_their_own_election_timeouts` cannot see the
    // difference and D-076's review planted exactly that mutation and watched it
    // live. What it buys is that range r's stream is r's alone: the seed a core is
    // given is a function of (node, range) and of nothing else, so a range added to
    // or taken out of the configuration moves no other range's timer relative to its
    // fellows (D-057, Q13).
    //
    // So this asks the node for three of its four ranges and compares the survivors'
    // election timers with the ones they drew beside the fourth. The range dropped is
    // the *first*, because four draws off one stream would give the survivors the
    // node's first three draws where they had its last three; dropping the last would
    // leave a shared stream looking right.
    //
    // The pair (CONTRIBUTING.md) is `OneSeedForEveryCore` beside it, the node with
    // D-057's keying abandoned: the same two runs, and its survivors' timers move
    // against each other. Measured before asserted (D-061): on each of seeds 1 to 4
    // the correct node's survivors keep every gap exactly, and the variant's move on
    // every one of the four.
    let for_ = std::time::Duration::from_millis(600);
    let four = ranges::ranges();
    let three: Vec<_> = four.iter().skip(1).cloned().collect();
    let one_seed = NodeVariants::of(&[NodeVariant::OneSeedForEveryCore]);
    let survivors: Vec<u64> = three.iter().map(|range| range.id.get()).collect();
    let of = |ticks: &BTreeMap<u64, u64>| {
        let kept: BTreeMap<u64, u64> = ticks
            .iter()
            .filter(|(range, _)| survivors.contains(range))
            .map(|(range, tick)| (*range, *tick))
            .collect();
        offsets(&kept)
    };
    for seed in 1..=4 {
        let with_four = ranges::first_campaign_ticks(&ranges::alone(seed, for_));
        let with_three = ranges::first_campaign_ticks(&ranges::alone_of(
            seed,
            for_,
            three.clone(),
            NodeVariants::correct(),
        ));
        println!(
            "ranges: seed {seed} campaign ticks with four ranges {with_four:?}, with three \
             {with_three:?}"
        );
        // D-096: the two system ranges campaign beside the three.
        assert_eq!(
            with_three.len(),
            three.len() + 2,
            "seed {seed}: the node of three user ranges and two system ranges campaigned with \
             {with_three:?}"
        );
        assert_eq!(
            of(&with_three),
            of(&with_four),
            "seed {seed}: the node's three ranges drew {with_three:?} without range \
             {} and {with_four:?} with it, so a range's timer is not its own",
            four[0].id.get()
        );
        // The pair: the same two runs on the node that seeds every core off one
        // stream, where taking a range out shifts every other range's draw.
        let buggy_four =
            ranges::first_campaign_ticks(&ranges::alone_of(seed, for_, four.clone(), one_seed));
        let buggy_three =
            ranges::first_campaign_ticks(&ranges::alone_of(seed, for_, three.clone(), one_seed));
        println!(
            "ranges: seed {seed} under OneSeedForEveryCore {buggy_four:?} then {buggy_three:?}"
        );
        assert_ne!(
            of(&buggy_three),
            of(&buggy_four),
            "seed {seed}: a node that seeds every core off one stream kept its survivors' \
             timers ({buggy_four:?} then {buggy_three:?}), so this check does not say what \
             it is for"
        );
    }
}

/// The second question D-066 answers, which the scenario above cannot ask: once a node
/// has re-seeded, which directory does its *next start* open?
///
/// The re-seed's own choice is made in the run above. This one is made in
/// `server::run`, before any store opens, over the listing beside the node, and until
/// this test nothing in the simulator asked it — the choice (`start_dir` since D-212) was
/// driven only by `reseed::tests` calling it directly, so a `run` that ignored it and opened
/// the directory configuration names every time passed the whole tree. That is the defect
/// a check that drives the helper instead of the thing under test leaves behind.
///
/// The evidence is what a wrong answer would cost: the configured directory is marked
/// lost, so a node that reopens it is refused a *second* time and re-seeds into a third
/// generation. One refusal in the whole run, and `node-g2` never built, is the start
/// having found the directory its re-seed left.
// PROPOSED(D-077): Q15's whole-node refusal, and the re-seed per replica.
#[test]
fn a_restarted_node_opens_the_directory_its_reseed_built_and_is_not_refused_again() {
    let for_ = std::time::Duration::from_millis(600);
    // D-096: the two system ranges go down with the node too.
    let every_range: BTreeSet<u64> = [ranges::ROOT_RANGE, ranges::META_RANGE]
        .into_iter()
        .chain((0..ranges::RANGES).map(|i| ranges::FIRST_RANGE + i))
        .collect();

    let (records, dirs) =
        ranges::refused_whole_restarted(1, for_, NodeVariants::correct(), RangeVariants::correct());
    sound(&records);
    let read = ranges::refusal(&records);

    assert_eq!(
        read.refusals, 1,
        "one refusal in the whole run: the restart opened the re-seeded directory and \
         was not refused on the old one's marker"
    );
    assert_eq!(
        read.replicas_refused, every_range,
        "and the one refusal is still the whole node's"
    );
    assert_eq!(
        dirs,
        BTreeMap::from([("node".to_owned(), true), ("node-g1".to_owned(), false)]),
        "the refused directory stays lost, the re-seed's generation is the live one, \
         and the restart built no third: {dirs:?}"
    );
    // The marks the re-seed made durable are what the restart read back: each replica that it
    // made is restated quarantined, on the disk's word rather than on the re-seed's. The start
    // makes no user range either (D-225), and the variant that does is seen here.
    let made = BTreeSet::from([ranges::ROOT_RANGE, ranges::META_RANGE]);
    let stated =
        |read: &ranges::Refusal| -> BTreeSet<u64> { read.incarnations.keys().copied().collect() };
    assert_eq!(
        (&read.marked, stated(&read)),
        (&made, made.clone()),
        "the refused mark of ranges 0 and 1 survives the crash and is restated, and the start \
         makes no other replica"
    );
    let (later, _) = ranges::refused_whole_restarted(
        1,
        for_,
        NodeVariants::of(&[NodeVariant::LaterStartMakesUserRanges]),
        RangeVariants::correct(),
    );
    let later = ranges::refusal(&later);
    assert_eq!(
        (&later.marked, stated(&later)),
        (&made, every_range),
        "LaterStartMakesUserRanges makes the user ranges at the second start, with no mark"
    );
    assert!(
        read.failures.is_empty(),
        "the restarted node runs: {:?}",
        read.failures
    );
}

/// A node that loses the new store too names every range that configuration places on it when it
/// refuses to start, the user ranges as well, though a start on a new store makes none of them
/// (D-225). The re-seed that follows makes ranges 0 and 1 again, and no other.
// D-225
#[test]
fn a_second_loss_names_every_range_and_makes_ranges_0_and_1_again() {
    let for_ = std::time::Duration::from_secs(2);
    let records = ranges::refused_whole_twice(1, for_, NodeVariants::correct());
    let read = ranges::refusal(&records);
    let system = BTreeSet::from([ranges::ROOT_RANGE, ranges::META_RANGE]);
    let user = (0..4).map(|n| ranges::FIRST_RANGE + n);
    let every: BTreeSet<u64> = system.iter().copied().chain(user).collect();
    assert_eq!(read.refusals, 1);
    assert_eq!(read.replicas_refused, every);
    let made: BTreeSet<u64> = read.incarnations.keys().copied().collect();
    assert_eq!(made, system);
}

/// The pair rule again, for the path this scenario asserts **absent**: a core that
/// reaches the snapshot threshold fails the run, and the check says why.
///
/// `Report::check` said this absence was asserted and it was not: on the unwired node
/// of D-076's day the dropped action left no `RaftSnapshot` record, so the review set
/// the scenario's threshold to twelve, every core asked for takes the host dropped,
/// and all three test targets stayed green. The node serves the action since D-083,
/// so at twelve every core takes a snapshot and the record is in the trace; the
/// scenario's own check, which keys on that record, is what fails the run now.
#[test]
fn a_core_that_asks_for_a_snapshot_action_fails_the_run() {
    // The correct scenario keeps its cores below the threshold, and passes.
    correct(1)
        .check()
        .expect("the scenario's own threshold is never reached");
    // Twelve entries is under any range's share of one run's writes, so every core
    // asks — and the node has nowhere to send the request.
    let report = ranges::asking_for_snapshots(1, 12);
    let violation = report
        .check()
        .expect_err("a run past this scenario's snapshot threshold is not caught");
    println!("ranges: a core reaching the snapshot threshold gives: {violation}");
    assert!(
        violation.contains("took or restated a snapshot"),
        "the violation names the snapshot the trace carries: {violation}"
    );
    assert!(
        violation.contains("asserts that path absent"),
        "the violation names the absence this scenario asserts: {violation}"
    );
}

/// The pair rule for the registration a refused read leaves behind
/// (`NodeVariant::RefusedReadLeft`): the node exactly as it was before D-076, whose
/// `reads` map grows for the life of the run.
///
/// D-076 fixed that leak and pinned `Replica::refuse` in a unit case, which is not
/// the node: D-076's review planted the leak back in `ServerHost::rejected`, left
/// `refuse` untouched, and every test in the tree stayed green. What sees it is
/// `READS_OUTSTANDING` — a replica's registrations bounded on the node's own path —
/// and at a bound of 8 this run caught it on 535 of 1 000 seeds.
///
/// **The bound is 38 since PR #109's merge with `main`** (D-076 point 12, re-measured
/// by D-076's own rule with the stream arms on the node), and this scenario's runs are
/// too short for the leak to reach it: **0 of 1 000 seeds** in release. So the catch is
/// asserted where the bound sees it — `sim/tests/node.rs`'s
/// `a_node_that_leaves_a_refused_reads_registration_behind_is_caught_on_the_node`,
/// under the raft arms — and what this run asserts, at every tier, is the **fault's
/// firing** (D-061): the leaking node holds more reads registered at once than the
/// correct node does on the same seeds, read from the high-water mark both trace
/// (`RaftReadsOutstanding`), and strictly more on some seed. Measured before it was
/// asserted (D-061), on the merged tree in release: the leaking node held at most 19
/// reads at once against the correct node's 4, and more than it on **1 000 of 1 000**
/// seeds, so the firing is asserted at every tier. The catch rate is still printed
/// here, and a catch that does happen is still required to be the bound's.
// PROPOSED(D-086): the read leak's catch moves to the arms; its firing stays here.
#[test]
fn a_node_that_leaves_a_refused_reads_registration_behind_is_caught() {
    let seeds = seeds();
    let results: Vec<(VariantOutcome, bool, u64, u64)> = sweep(seeds, |seed| {
        let worst = |report: &ranges::Report| {
            report
                .checked
                .reads_outstanding_worst()
                .map_or(0, |(_, _, outstanding)| outstanding)
        };
        let leaking = ranges::run(
            seed,
            Variants::default(),
            NodeVariants::of(&[NodeVariant::RefusedReadLeft]),
        );
        // Checked before the correct node runs, since a panic in the check leaves the last
        // run's trace (D-198).
        let outcome = VariantOutcome::reported(leaking.check());
        let named = outcome
            .violation()
            .is_some_and(|violation| violation.contains("registered reads"));
        let leaking_worst = worst(&leaking);
        let correct = ranges::run(seed, Variants::default(), NodeVariants::correct());
        (outcome, named, leaking_worst, worst(&correct))
    });
    let caught = results
        .iter()
        .filter(|(outcome, _, _, _)| outcome.violation().is_some())
        .count();
    let named = results.iter().filter(|(_, named, _, _)| *named).count();
    let leaking_worst = results.iter().map(|(_, _, l, _)| *l).max().unwrap_or(0);
    let correct_worst = results.iter().map(|(_, _, _, c)| *c).max().unwrap_or(0);
    let seeds_the_leak_shows_on = results.iter().filter(|(_, _, l, c)| l > c).count();
    let seeds_the_leak_hides_on = results.iter().filter(|(_, _, l, c)| l < c).count();
    let rate = caught as f64 * 100.0 / seeds as f64;
    println!(
        "ranges: RefusedReadLeft caught on {caught}/{seeds} seeds ({rate:.1}%), {named} of them \
         by the outstanding-reads bound; the leaking node held at most {leaking_worst} reads \
         at once against the correct node's {correct_worst}, and held more than it on \
         {seeds_the_leak_shows_on} seeds"
    );
    // The firing, at every tier: a leak that the bound of 38 does not reach here is
    // still a map that grows where the correct node's does not.
    assert!(
        seeds_the_leak_shows_on > 0,
        "the node that keeps every read it refuses never held more reads than the correct \
         node over {seeds} seeds, so the leak was not injected"
    );
    assert_eq!(
        seeds_the_leak_hides_on, 0,
        "on {seeds_the_leak_hides_on} seeds the leaking node held fewer reads at once than the \
         correct node, which a map that only grows cannot do: the variant is not the leak"
    );
    // A catch here is the bound's or it is not this pair's; the catch itself is
    // asserted under the raft arms, where the bound sees it (D-076 point 12).
    assert_decided(results.iter().map(|(outcome, _, _, _)| outcome));
    assert_eq!(
        named,
        caught,
        "{} of the {caught} seeds caught were caught by something other than the \
         outstanding-reads bound, which is not what this pair is for",
        caught - named
    );
}

/// The seeds a run whose verdict holds on every seed runs beside the one it is paired with:
/// a tenth of the tier and never fewer than twenty, as `sim/tests/node.rs`'s
/// `high_rate_share` (D-061). Each was measured over a thousand first.
// D-180
fn share() -> u64 {
    (seeds() / 10).max(seeds().min(20))
}

/// What `run` made of each of `seeds` seeds, every one of which must hold.
// D-180
fn each<T: Send>(seeds: u64, run: impl Fn(u64) -> Result<T, String> + Sync + Send) -> Vec<T> {
    let (held, failed): (Vec<_>, Vec<_>) = sweep(seeds, run).into_iter().partition(Result::is_ok);
    let failed: Vec<String> = failed.into_iter().filter_map(Result::err).collect();
    assert!(
        failed.is_empty(),
        "{} of {seeds} seeds:\n{}",
        failed.len(),
        failed.join("\n")
    );
    held.into_iter().filter_map(Result::ok).collect()
}

/// The least and the most of one figure over the seeds.
// D-180
fn spread<T>(seeds: &[T], figure: impl Fn(&T) -> u64) -> (u64, u64) {
    let figures = || seeds.iter().map(&figure);
    (figures().min().unwrap_or(0), figures().max().unwrap_or(0))
}

/// What the checks that can have nothing to judge had to judge over a sweep's runs: check
/// 13's incoming voters, and the range layer's.
// D-216
#[derive(Default)]
struct Asked(std::sync::Mutex<(IncomingJudged, Judged)>);

impl Asked {
    fn add(&self, records: &[TraceRecord]) {
        let (incoming, judged) = (placeholder::incoming(records), invariants::judged(records));
        let mut sums = tally(&self.0);
        sums.0 += incoming;
        sums.1 += judged;
    }

    fn print(self, what: &str) {
        let (incoming, judged) = self.0.into_inner().unwrap();
        println!("ranges: {what}: {judged}");
        println!("ranges: {what}: {incoming}");
    }
}

/// Runs node 5's cut from range 0 under `arm` and prints what passed between it and its
/// leader.
// D-180
fn cut_off(seeds: u64, arm: Arm) {
    let asked = Asked::default();
    let traffic = each(seeds, |seed| {
        let run = placeholder::cut(seed, arm)?;
        asked.add(&run.records);
        run.check()
    });
    asked.print(&format!("node 5 cut off from range 0, {arm:?}"));
    let of = |figure: fn(&Traffic) -> usize| spread(&traffic, |t| figure(t) as u64);
    let silences: Vec<u64> = traffic
        .iter()
        .filter_map(|t| t.gave_up_after)
        .map(|after| u64::try_from(after.as_micros()).expect("small"))
        .collect();
    println!(
        "ranges: node 5 cut off from range 0, {arm:?}, on {seeds} seeds, least and most a seed: \
         appends {:?}, rejections {:?}, received {:?}, streams {:?}, chunks {:?} and {:?} of \
         their answers sent back; of the replica it held, appends {:?}, acknowledgements {:?} \
         and answers sent back {:?}; lookups {:?}; the change given up on {} seeds, after {:?} \
         us of silence",
        of(|t| t.appends),
        of(|t| t.rejections),
        of(|t| t.received),
        of(|t| t.streams),
        of(|t| t.chunks),
        of(|t| t.chunks_returned),
        of(|t| t.held_appends),
        of(|t| t.held_answers),
        of(|t| t.held_returned),
        of(|t| t.lookups),
        silences.len(),
        spread(&silences, |silence| *silence),
    );
}

/// A node cut off from every replica of range 0, with no address for the leader that takes
/// it into a range (`placeholder::cut`). Each answer of the node's goes back to where the
/// request came from: its placeholder's rejections, and the answers of the replica that it holds
/// of another range the same leader leads. So it is fed inside the cut. Before something brings
/// it a route it sends that leader nothing but such answers, each to one request, and after that
/// nothing goes back: it learns the address from no sender. On every seed.
// D-180
// D-230
#[test]
fn a_node_without_a_route_answers_its_leader_and_is_fed_without_range_zero() {
    cut_off(seeds(), Arm::Correct);
}

/// The pair, `UnroutedAnswerDropped`, the node before D-230, in the same cut. Its
/// placeholder's rejections reach the leader, each answering one append, and draw a snapshot
/// stream inside the cut. Nothing else of the node's goes there: no answer to a chunk, and no
/// acknowledgement by the replica it holds. The snapshot installs only after range 0 has
/// answered. Check 25 is the first to say so. On every seed.
// D-180
// D-230
#[test]
fn a_placeholder_that_only_rejects_without_a_route_is_not_fed_before_range_zero_answers() {
    cut_off(share(), Arm::Before);
}

/// The same cut with the leader's address in the node's configuration, the control: every
/// answer has a route, so nothing goes back to a sender, the replica acknowledges, and the
/// range is fed inside the cut. Without it the test above could not tell a node that has no
/// route from a cut too short to feed any node.
// D-180
#[test]
fn a_placeholder_with_a_configured_route_is_fed_without_range_zero() {
    cut_off(share(), Arm::Configured);
}

/// The same cut, with the leader a voter of the other range from before node 5's crash. The
/// configuration of that range is on node 5 and carries the address (D-223), so the correct
/// node needs no configured one: it answers its leader over that route from its start on, sends
/// nothing back to a sender, asks range 0 for nothing and is fed inside the cut. On every seed.
// D-223
#[test]
fn a_placeholder_whose_leader_another_range_names_is_fed_without_range_zero() {
    cut_off(share(), Arm::Named);
}

/// `UnroutedAnswerDropped` and `PlaceholderRefusalDropped`, the node before D-180, in the same
/// cut: the leader's appends reach it, it sends its leader nothing, and no stream is opened.
/// Check 25 catches it too. The leader hears nothing of the node for ten maximum election timeouts
/// and gives up the change that was to add it (D-245). It sends the node nothing more of the range,
/// so the node is not fed after the cut either. On every seed.
// D-180
// D-230
// D-245
#[test]
fn a_node_that_drops_a_placeholders_rejection_leaves_its_leader_deaf() {
    cut_off(share(), Arm::Dropped);
}

/// The same node with a leader that never gives a change up, `SilentServerHoldsTheChange`, the
/// leader before D-245. It hears nothing for the whole cut, opens no stream there and waits, and
/// it feeds the node after the cut, once range 0 has answered the node. So what the test before
/// this one sees is the leader's doing: the node could have been fed. On every seed.
// D-245
#[test]
fn a_leader_that_never_gives_a_change_up_feeds_a_node_that_was_silent_for_long() {
    cut_off(share(), Arm::Awaited);
}

/// Prints what the leader of a voter lost in an outage of range 0 did with its clients'
/// reads.
// D-180
fn reads(what: &str, reads: &[placeholder::Reads]) {
    println!(
        "ranges: a voter lost while range 0 has no leader, {what}, on {} seeds, least and \
         most a seed: heard after {:?} ms, {:?} reads dropped and {:?} refused, at most {:?} \
         registered at once, fed after {:?} ms and its loss settled after {:?} ms, counted able \
         to confirm for {:?} us",
        reads.len(),
        spread(reads, |r| r.heard_after.as_millis() as u64),
        spread(reads, |r| r.dropped),
        spread(reads, |r| r.refused as u64),
        spread(reads, |r| r.outstanding),
        spread(reads, |r| r.fed_after.as_millis() as u64),
        spread(reads, |r| r.settled_after.as_millis() as u64),
        spread(reads, |r| r.able_for.as_micros() as u64),
    );
}

/// A voter that loses its store while range 0 has no leader, its range led by a node that
/// joined (`placeholder::lost_voter`). The placeholder's first frame of rejections tells the
/// leader what no silence could. At the instant it arrives the leader forgets the store it
/// knew (D-042), traces `RaftReadsConfirmable { confirmable: false }` (D-129) and drops the
/// reads that wait. It refuses every later one, and goes on committing. The node's answers to
/// the snapshot's chunks go back too, so it is fed and its loss is settled (D-212) while range 0
/// is silent. On every seed.
// D-180
// D-230
#[test]
fn a_lost_voters_leader_is_told_that_it_can_confirm_no_read() {
    let asked = Asked::default();
    let held = each(seeds(), |seed| {
        let (node, ranges) = (NodeVariants::correct(), RangeVariants::correct());
        let run = placeholder::lost_voter(seed, node, ranges)?;
        asked.add(&run.records);
        run.check()
    });
    asked.print("a voter lost while range 0 has no leader, the correct node");
    reads("the correct node", &held);
}

/// The pair, `UnroutedAnswerDropped`, the node before D-230: the leader is told all the same, by a
/// node that sends it nothing but rejections, and that is never fed. On every seed.
// D-230
#[test]
fn a_lost_voter_that_only_rejects_is_told_of_and_stays_empty() {
    let dropped = RangeVariants::of(&[RangeVariant::UnroutedAnswerDropped]);
    let held = each(share(), |seed| {
        placeholder::lost_voter(seed, NodeVariants::correct(), dropped)?.check()
    });
    reads("UnroutedAnswerDropped", &held);
}

/// The pair, `PlaceholderRefusalDropped`: the leader hears nothing from the voter, counts it
/// able, registers every read, and its node stops on `READS_OUTSTANDING`'s 38. That is seed
/// 833 of the ordinary sharded sweep, built on every seed.
// D-180
#[test]
fn a_lost_voters_leader_that_is_told_nothing_keeps_every_read() {
    let node = NodeVariants::of(&[NodeVariant::PlaceholderRefusalDropped]);
    let caught = each(share(), |seed| {
        placeholder::lost_voter(seed, node, RangeVariants::correct())?.caught()
    });
    reads("PlaceholderRefusalDropped", &caught);
}

/// Prints what a node with two receive slots did with two streams from a leader that it has no
/// route to and one from a leader that it has a route to.
// D-180
fn slots(what: &str, slots: &[placeholder::Slots]) {
    println!(
        "ranges: two streams without a route and one with, {what}, on {} \
         seeds, least and most a seed: {:?} chunks of the two and {:?} answers to them sent back, \
         {:?} waits of the third, fed after {:?} ms",
        slots.len(),
        spread(slots, |s| s.unrouted as u64),
        spread(slots, |s| s.returned as u64),
        spread(slots, |s| s.waits as u64),
        spread(slots, |s| s
            .fed_after
            .map_or(0, |after| after.as_millis() as u64)),
    );
}

/// A node at a receive cap of two with two streams from a leader that it has no route to, and then
/// one from a leader that it has a route to (`placeholder::three_streams`). Its answers to the
/// two go back to where the chunks came from. So all three are fed, and no stream keeps a slot
/// from the next. On every seed.
// D-180
// D-230
#[test]
fn streams_without_a_route_are_answered_and_leave_their_receive_slots() {
    let asked = Asked::default();
    let held = each(seeds(), |seed| {
        let (node, ranges) = (NodeVariants::correct(), RangeVariants::correct());
        let run = placeholder::three_streams(seed, node, ranges, Third::NamesAnother)?;
        asked.add(&run.records);
        run.check()
    });
    asked.print("two streams without a route and one with, the correct node");
    slots("the correct node", &held);
}

/// The same at a receive cap of one. A stream without a route holds the only slot first, and node 5
/// never takes in two at once. All three are fed, so that one gives the slot back when it ends. On
/// every seed.
///
/// On a seed in a thousand or so each stream comes only when the one before it is whole. It waits
/// for that one's install then, and not for the slot. On all the others one waits for the slot.
// D-230
#[test]
fn a_stream_without_a_route_gives_its_receive_slot_back_when_it_ends() {
    let (held, waited): (Vec<_>, Vec<_>) = each(share(), |seed| {
        placeholder::three_streams_at_one_slot(seed)?.one_after_the_other()
    })
    .into_iter()
    .unzip();
    slots("the correct node at one slot", &held);
    let alone = waited.iter().filter(|waited| !**waited).count() as u64;
    println!(
        "ranges: no stream waited for the only slot on {alone} seeds of {}",
        share()
    );
    assert!(
        alone <= 1 + share() / 200,
        "no stream waited for the only slot on {alone} seeds of {}",
        share()
    );
}

/// The pair, `UnroutedAnswerDropped`, the node before D-230: no answer to a chunk of the two leaves,
/// and neither is ever fed. The third is fed whole and never told to wait for a slot, since the
/// first two take none. On every seed.
// D-180
// D-230
#[test]
fn streams_that_a_node_does_not_answer_are_never_fed() {
    let dropped = RangeVariants::of(&[RangeVariant::UnroutedAnswerDropped]);
    let caught = each(share(), |seed| {
        let node = NodeVariants::correct();
        placeholder::three_streams(seed, node, dropped, Third::NamesAnother)?.unfed()
    });
    slots("UnroutedAnswerDropped", &caught);
}

/// The same three streams, with the leader of the first two a voter of the third range. The
/// snapshot of the third brings its address (D-223), and no entry past the snapshot does. So even
/// a node that sends no answer to a chunk back, under `UnroutedAnswerDropped`, can answer the first
/// two from there on and is fed them too, while range 0 has no leader. On every seed.
///
/// The third's leader may compact its log again while it sends that snapshot, and send a second
/// one. The node answers the first two before the second is there, so its route is from the
/// snapshot that made the replica.
// D-223
#[test]
fn a_snapshots_configuration_is_a_route_to_the_leader_of_two_other_ranges() {
    let fed = each(share(), |seed| {
        let node = NodeVariants::correct();
        let ranges = RangeVariants::of(&[RangeVariant::UnroutedAnswerDropped]);
        placeholder::three_streams(seed, node, ranges, Third::NamesTheLeader)?.told_by_a_snapshot()
    });
    slots("the third names the leader of the two", &fed);
}

/// Runs two voters that start again while range 0 has no leader, and prints how soon each range
/// had one of them for its leader.
// D-223
fn elect_again(
    what: &str,
    seeds: u64,
    run: impl Fn(u64) -> Result<Restarted, String> + Sync + Send,
) {
    let asked = Asked::default();
    let elected = each(seeds, |seed| {
        let run = run(seed)?;
        asked.add(&run.records);
        run.check()
    });
    asked.print(what);
    for (at, half) in ["the range", "its right half"].iter().enumerate() {
        if elected[0].len() > at {
            let (least, most) = spread(&elected, |after| after[at].as_millis() as u64);
            println!("ranges: {what}: {half} led after {least} to {most} ms on {seeds} seeds");
        }
    }
}

/// Two voters that joined start again on their own stores. They are most of their range and hold
/// all of its log. Every node is up, and range 0 has no voter that may lead
/// (`addresses::restarted`). The configuration on each carries the other's address (SHARD.md
/// §7), so they elect a leader and ask range 0 for nothing. On every seed.
// D-223
#[test]
fn voters_that_joined_elect_a_leader_while_range_zero_has_none() {
    elect_again(
        "two voters that joined, range 0 without a leader",
        seeds(),
        |seed| addresses::restarted(seed, Outage::NobodyMayLead, RangeVariants::correct()),
    );
}

/// Two of the three first nodes lose their stores, and node 1 leads every range and can confirm no
/// read of range 0 any more. A range gets a voter on a node that node 1 has to look up in range 0 for
/// it, and range 0 answers nothing else than where a node is (`two_lost::replaced`). On every seed.
// D-277
#[test]
fn a_range_on_two_lost_stores_gets_a_voter_that_its_leader_has_to_look_up() {
    let seeds = seeds();
    let took = each(seeds, two_lost::replaced);
    let (least, most) = spread(&took, |took| took.as_millis() as u64);
    println!("ranges: a voter after two lost stores: {least} to {most} ms on {seeds} seeds");
}

/// The same with every bootstrap node down, in a range that has split: its right half has the
/// addresses in the configuration that the split's apply wrote. On every seed.
// D-223
#[test]
fn voters_that_joined_lead_both_halves_with_every_bootstrap_node_down() {
    elect_again("two halves, every bootstrap node down", share(), |seed| {
        addresses::restarted(seed, Outage::AllDown, RangeVariants::correct())
    });
}

/// The same once the left half has moved off node 5, so that on node 4 only the configuration
/// that the split's apply wrote says where node 5 is. On every seed.
// D-223
#[test]
fn voters_that_joined_lead_a_right_half_that_alone_names_both() {
    elect_again(
        "the right half alone, every bootstrap node down",
        share(),
        |seed| addresses::restarted(seed, Outage::RightHalfAlone, RangeVariants::correct()),
    );
}

/// Two voters that joined under `variant`, in each outage: nobody is elected in five seconds,
/// each drops its requests to the other and asks range 0 in vain, and check 25 says so.
// D-223
fn no_route_between_them(variant: RangeVariant) {
    for outage in [
        Outage::NobodyMayLead,
        Outage::AllDown,
        Outage::RightHalfAlone,
    ] {
        let words = each(share(), |seed| {
            addresses::restarted(seed, outage, RangeVariants::of(&[variant]))?.caught()
        });
        println!(
            "ranges: {variant:?}, {outage:?}: on {} seeds: {}",
            words.len(),
            words[0]
        );
    }
}

/// A voter that was away while node 4 joined the range answers node 4, though it has no address
/// of it and range 0 has no leader to ask. So node 4 is elected.
// D-230
#[test]
fn a_voter_that_lags_answers_a_voter_that_it_has_no_address_of() {
    let elected = each(share(), |seed| {
        lags::lagging(seed, RangeVariants::correct())?.check()
    });
    println!(
        "ranges: a voter that lags: on {} seeds a leader after {:?} to {:?}",
        elected.len(),
        elected.iter().min().expect("a seed"),
        elected.iter().max().expect("a seed")
    );
}

/// The pair, `UnroutedAnswerDropped`, the node before D-230: its answers are dropped, and nobody
/// is elected. On every seed.
// D-230
#[test]
fn a_voter_that_lags_elects_nobody_where_its_answers_are_dropped() {
    let words = each(share(), |seed| {
        let dropped = RangeVariants::of(&[RangeVariant::UnroutedAnswerDropped]);
        lags::lagging(seed, dropped)?.caught()
    });
    println!(
        "ranges: UnroutedAnswerDropped, a voter that lags: on {} seeds: {}",
        words.len(),
        words[0]
    );
}

/// The pair, `EntryLeavesOutAddresses`, the server before D-223. On every seed.
// D-223
#[test]
fn voters_that_joined_elect_nobody_where_the_entry_leaves_their_addresses_out() {
    no_route_between_them(RangeVariant::EntryLeavesOutAddresses);
}

/// The pair, `StartIgnoresAddresses`: the entry carries them and the start does not read them.
/// On every seed.
// D-223
#[test]
fn voters_that_joined_elect_nobody_where_a_start_ignores_their_addresses() {
    no_route_between_them(RangeVariant::StartIgnoresAddresses);
}

/// A bootstrap voter was down while node 4 joined its range, and the log has been compacted past
/// that (`addresses::fed_a_live_install`). A snapshot replaces the replica that runs on it, and
/// is all that tells it where node 4 is. The two elect a leader without the other bootstrap
/// nodes. On every seed.
// D-223
#[test]
fn a_voter_that_was_fed_while_it_ran_reaches_the_server_that_joined_meanwhile() {
    elect_again(
        "a voter fed a live install, range 0 without a leader",
        share(),
        |seed| addresses::fed_a_live_install(seed, TheTwo::RunOn, RangeVariants::correct()),
    );
}

/// The same, and the two start again when the others go down. The voter that was fed has node
/// 4's address from what the install wrote to its disk, and from nothing else: its log begins
/// after the change. On every seed.
// D-223
#[test]
fn a_voter_that_was_fed_while_it_ran_starts_again_with_what_the_install_wrote() {
    elect_again(
        "a voter fed a live install starts again, range 0 without a leader",
        share(),
        |seed| addresses::fed_a_live_install(seed, TheTwo::StartAgain, RangeVariants::correct()),
    );
}

/// The pair, `EntryLeavesOutAddresses`: the snapshot's configuration has no address either, so
/// the voter that was fed can ask node 4 for nothing. Node 4 looked its address up before range 0
/// fell silent. So node 4 asks, is answered where its requests came from, and is elected. On every
/// seed. Check 25 catches the variant where the other voter stood too.
// D-223
// D-230
#[test]
fn a_voter_that_knows_the_address_of_one_that_was_fed_is_elected_without_an_address_in_the_entry() {
    let words = each(share(), |seed| {
        let leaves_out = RangeVariants::of(&[RangeVariant::EntryLeavesOutAddresses]);
        addresses::fed_a_live_install(seed, TheTwo::RunOn, leaves_out)?.led_by_the_one_that_knows()
    });
    let caught: Vec<&String> = words.iter().flatten().collect();
    println!(
        "ranges: EntryLeavesOutAddresses, a live install: a leader on {} seeds, and check 25 on {}: \
         {:?}",
        words.len(),
        caught.len(),
        caught.first()
    );
}

/// The same with `UnroutedAnswerDropped`, so without D-223 and without D-230: the voter that was fed
/// drops its requests to node 4 and its answers to it, and nobody is elected. On every seed.
// D-223
#[test]
fn a_voter_that_was_fed_while_it_ran_elects_nobody_where_the_entry_leaves_addresses_out() {
    let words = each(share(), |seed| {
        let neither = RangeVariants::of(&[
            RangeVariant::EntryLeavesOutAddresses,
            RangeVariant::UnroutedAnswerDropped,
        ]);
        addresses::fed_a_live_install(seed, TheTwo::RunOn, neither)?.caught()
    });
    println!(
        "ranges: EntryLeavesOutAddresses and UnroutedAnswerDropped, a live install: on {} \
         seeds: {}",
        words.len(),
        words[0]
    );
}

/// The pair while the operator changes the files. Those of the bootstrap nodes, one of which
/// leads both changes, name nodes 4 and 5 already, and the two's own files do not name each
/// other yet. The leader asks range 0 all the same, so its entries carry both addresses.
// D-223
#[test]
fn a_leader_whose_own_file_names_a_joining_server_still_carries_its_address() {
    let after = each(share(), |seed| {
        let correct = RangeVariants::correct();
        addresses::restarted_where_the_leaders_file_names_them(seed, correct)?.check()
    });
    println!(
        "ranges: the leader's file names them: on {} seeds a leader after {:?} to {:?}",
        after.len(),
        after.iter().flatten().min(),
        after.iter().flatten().max()
    );
}

/// The same with `LeaderTrustsItsFile`: the leader does not ask, and the entries carry no
/// address. On every seed.
// D-223
#[test]
fn voters_that_joined_elect_nobody_where_the_leader_trusts_its_own_file() {
    let words = each(share(), |seed| {
        let trusts = RangeVariants::of(&[RangeVariant::LeaderTrustsItsFile]);
        addresses::restarted_where_the_leaders_file_names_them(seed, trusts)?.caught()
    });
    println!(
        "ranges: LeaderTrustsItsFile: on {} seeds: {}",
        words.len(),
        words[0]
    );
}

/// Builds a split beside its right half as `case` says on each of `seeds` seeds, every node
/// under `range`, asks `verdict` of each run, and prints what the splits found and left, and what
/// the checks had to judge.
// D-214
fn beside(
    seeds: u64,
    case: Case,
    range: RangeVariants,
    verdict: fn(&Beside) -> Result<Found, String>,
) {
    let asked = Asked::default();
    let found = each(seeds, |seed| {
        let run = held::beside(seed, case, range)?;
        asked.add(&run.records);
        verdict(&run)
    });
    asked.print(&format!("a split beside its right half, {case:?}, {range}"));
    println!(
        "ranges: a split beside its right half, {case:?}, {range}, on {seeds} seeds: least and \
         most a seed, the node's range {:?} entries past the split, {:?} of its {} keys on the \
         node's disk at the end; it followed its leader on {}",
        spread(&found, |f| f.ahead),
        spread(&found, |f| f.kept as u64),
        case.keys().len(),
        found.iter().filter(|f| f.follows).count(),
    );
}

/// A split that a node's log brings it after its right half has (`held::beside`). The node lost
/// its store, the right half's leader reached it first, and the right half it holds is past the
/// split. The split's apply changes the parent and leaves that right half as it is: one replica
/// of it, every key of it on the disk, and it follows its leader. On every seed.
// D-214
#[test]
fn a_split_leaves_a_right_half_that_reached_its_node_first() {
    let correct = RangeVariants::correct();
    beside(seeds(), Case::Voter, correct, Beside::check);
}

/// The same where the node starts again before the split reaches it, so it holds the right half
/// from that start. On every seed.
// D-214
#[test]
fn a_split_leaves_a_right_half_that_its_node_started_with() {
    let correct = RangeVariants::correct();
    beside(share(), Case::Restarted, correct, Beside::check);
}

/// The same where the parent has split twice. Both right halves reached the node first, and the
/// parent's log brings both splits, each beside its own. No voter is changed. The first split gives
/// the parent a descriptor, whose span the second right half lies in. Check 8 names the two on
/// every seed, from the first split to the second: **asserted open**.
// D-214
#[test]
fn a_split_after_another_leaves_a_right_half_that_reached_its_node_first() {
    let correct = RangeVariants::correct();
    beside(share(), Case::Twice, correct, Beside::check);
}

/// The same where the right half has split since, and has left the node: what reached the node
/// first is the right half's own right half, and the right half does not come. The split's apply
/// leaves that part as it is and makes nothing over it. Check 8 has the node wait for the right
/// half from there. On every seed.
// D-214
#[test]
fn a_split_leaves_a_part_of_its_right_half_that_reached_its_node_first() {
    let correct = RangeVariants::correct();
    beside(seeds(), Case::Part, correct, Beside::check);
}

/// The same on a node that was no voter of the parent at the split, whose apply removes the keys
/// of the right half's span where the node holds none of it. Here it holds the right half, or
/// a part of it alone. The parent's log then holds a change of its voters below the split, and
/// that change's apply gives the parent its whole old span beside what is there. Check 8 names
/// it on every seed, before the split: **asserted open**.
// D-214
#[test]
fn a_split_its_node_had_no_vote_in_leaves_the_right_half_its_keys() {
    let correct = RangeVariants::correct();
    beside(seeds(), Case::NonVoter, correct, Beside::check);
    beside(share(), Case::NonVoterPart, correct, Beside::check);
}

/// The node before D-214. Its split's apply does not look for the right half, and takes no hold of
/// it. A placeholder did not vote then. Where it does, that hold is what keeps a vote that is on
/// its way to the disk apart from the apply that makes the replica, so this variant alone loses
/// such votes too, on nodes that the runs below are not about, and check 20 says so.
// D-251
fn before_d_214() -> RangeVariants {
    RangeVariants::of(&[
        RangeVariant::SplitIgnoresHeldRightHalf,
        RangeVariant::PlaceholderNeverVotes,
        RangeVariant::OpenSplitsUnnamed,
        RangeVariant::TakesInARow,
        RangeVariant::MetaReadAtEachApply,
    ])
}

/// The pair, `SplitIgnoresHeldRightHalf`, the apply before D-214, on a voter of the parent. The
/// split makes the right half a second time, under the core that the install gave it. Check 8's
/// created-twice clause names it. No other fold does, but for the overlap clause where the parent
/// has split twice, which names what it names on the correct node. The node ends there: it cannot
/// open the store that the split made, or it refuses the next entry that the right half commits
/// (`Beside::caught`). Where a part of the right half is there, the split makes the right half
/// over it, the overlap clause alone names the two, and the node goes on. On every seed.
// D-214
// D-294: the node ends at what it refuses. It went on before.
#[test]
fn a_split_that_ignores_a_right_half_makes_one_over_it() {
    for case in [Case::Voter, Case::Restarted, Case::Twice, Case::Part] {
        beside(share(), case, before_d_214(), Beside::caught);
    }
}

/// The same pair on a node that was no voter of the parent: the split removes every key that the
/// node holds of the right half, or of a part of it. Check 8's install clause names it. On every
/// seed.
// D-214
#[test]
fn a_split_that_ignores_a_right_half_removes_its_keys() {
    for case in [Case::NonVoter, Case::NonVoterPart] {
        beside(share(), case, before_d_214(), Beside::caught);
    }
}

/// A split that a node's log brings it once it has left the right half (`left::split_after`). The
/// node made its mark of the right half since it started, so no start has read it, and the split's
/// apply runs in another task than the one that made it. It sees the mark and makes no right half.
/// The range takes the node in again later, and its leader feeds it. On every seed.
///
/// The pair, `ReturnsBelowRemoval`: the split asks no mark and makes the right half of before the
/// node left it. Check 23 names that, and no other fold does. On every seed.
///
/// Both on the correct node, whose parent range comes back by a snapshot from before the split,
/// and on the node before D-225, whose parent comes back by its log alone.
// D-211
// D-225: on the correct node too.
#[test]
fn a_split_makes_no_right_half_that_its_node_left_since_it_started() {
    for back in [Back::Snapshot, Back::Log] {
        let asked = Asked::default();
        let after = each(share(), |seed| {
            let run = left::split_after(seed, RangeVariants::correct(), back)?;
            asked.add(&run.records);
            run.check()
        });
        asked.print(&format!(
            "a split after its right half was left, its parent back by {back:?}"
        ));
        println!(
            "ranges: a split after its right half was left, its parent back by {back:?}, on {} \
             seeds, least and most a seed: {:?} ms after the removal",
            after.len(),
            spread(&after, |after| after.as_millis() as u64),
        );
        let asks_no_mark = RangeVariants::of(&[RangeVariant::ReturnsBelowRemoval]);
        each(share(), |seed| {
            left::split_after(seed, asks_no_mark, back)?.caught()
        });
    }
}

/// Prints what the installs left whose nodes still had deletes of their range to apply, and
/// returns how the two sides waited for each other.
// D-220
fn beside_deletes(what: &str, found: &[queued::Found]) -> SwitchWaits {
    let mut waits = SwitchWaits::default();
    found.iter().for_each(|f| waits.add(f.waits));
    let runs = |of: fn(&queued::Found) -> bool| found.iter().filter(|f| of(f)).count();
    println!(
        "ranges: an install beside {} deletes that wait, {what}, on {} seeds: least and most a \
         seed, {:?} of them applied once the switch had its number, {:?} keys lost and {:?} found \
         missing by a client; {} seeds lost a key, a client found one missing on {}, and the \
         store refused an entry on {}; a job waited for the install {}, and the install for a \
         job {}",
        queued::KEYS,
        found.len(),
        spread(found, |f| f.late as u64),
        spread(found, |f| f.lost as u64),
        spread(found, |f| f.unread as u64),
        runs(|f| f.lost > 0),
        runs(|f| f.unread > 0),
        runs(|f| f.refused),
        waits.jobs,
        waits.for_jobs,
    );
    waits
}

/// An install that meets deletes of its range in its node's queue (`queued::queued`). The
/// snapshot has every deleted key again. The deletes wait for the install, or it waits for them,
/// so every key is on the node at the end and a client reads each there once the node leads. On
/// every seed, and every tier has both waits.
// D-220
#[test]
fn an_install_keeps_the_keys_whose_deletes_wait_on_its_node() {
    let asked = Asked::default();
    let found = each(seeds(), |seed| {
        let run = queued::queued(seed, NodeVariants::correct())?;
        asked.add(&run.records);
        run.check()
    });
    asked.print("an install beside deletes that wait, the correct node");
    let waits = beside_deletes("the correct node", &found);
    assert!(
        waits.jobs.times > 0 && waits.for_jobs.times > 0,
        "one of the two sides never waited: {waits}"
    );
}

/// The pair, `JobsRunInsideTheSwitch`, the hold before D-220. The deletes that run once the
/// engine has numbered the switch stay on top of the snapshot's keys, and those keys are gone: on
/// 977 of a thousand seeds. On 248 of them the node leads, and a client that reads the keys there
/// finds them missing, which breaks linearizability, and check 24 names the install that left them
/// out (D-216). On the other 729 a delete still runs when the install ends, and the range fails on
/// that node.
// D-220
#[test]
fn an_install_loses_the_keys_whose_deletes_run_inside_it() {
    let node = NodeVariants::of(&[NodeVariant::JobsRunInsideTheSwitch]);
    let found = each(share(), |seed| queued::queued(seed, node)?.caught());
    beside_deletes("JobsRunInsideTheSwitch", &found);
    let share_of = |of: fn(&queued::Found) -> bool| {
        found.iter().filter(|f| of(f)).count() as f64 / found.len() as f64
    };
    assert!(
        share_of(|f| f.lost > 0) > 0.5 && share_of(|f| f.unread > 0) > 0.05,
        "too few seeds lost a key, or too few clients found one missing: {found:?}"
    );
}

/// How long after the cut the ranges of `ranges::slots` were back on the correct node.
// D-238
fn third(fate: Fate, seeds: u64) {
    let asked = Asked::default();
    let back = each(seeds, |seed| {
        let run = slots::third(seed, NodeVariants::correct(), fate)?;
        asked.add(&run.records);
        run.check()
    });
    let what = format!("a third range for two slots, {fate:?}");
    asked.print(&what);
    println!(
        "ranges: {what}, on {seeds} seeds, least and most a seed: back {:?} ms after the cut",
        spread(&back, |back| back.as_millis() as u64),
    );
}

/// Two streams hold both receive slots of a node that lost its store, and their ranges leave it
/// while it is cut off (`slots::third`). Nobody goes on with them, and the third range gets one of
/// the slots as soon as its leader asks. Beside it the same run in which nobody leaves: all three
/// ranges come back. On every seed.
// D-238
#[test]
fn a_range_comes_back_to_a_node_whose_slots_are_held_for_ranges_that_left_it() {
    third(Fate::Leave, seeds());
    third(Fate::Stay, share());
}

/// The pair, `StuckSlotIsKept`, the node before D-238: the third range's leader asks for ten
/// seconds, is told to wait each time, and gets no slot. On every seed.
// D-238
#[test]
fn a_range_stays_out_of_a_node_that_keeps_every_slot_for_ranges_that_left_it() {
    let kept = NodeVariants::of(&[NodeVariant::StuckSlotIsKept]);
    let waits = each(share(), |seed| {
        slots::third(seed, kept, Fate::Leave)?.kept_out()
    });
    println!(
        "ranges: a third range for two slots, StuckSlotIsKept, on {} seeds, least and most a seed: \
         told to wait {:?} times and never back",
        waits.len(),
        spread(&waits, |waits| *waits as u64),
    );
}

/// Runs a change that waits for range 0's word on a joining server until `end`, on the correct
/// nodes, and prints what the waits came to.
// D-223
fn wait_until(what: &str, end: End) {
    let asked = Asked::default();
    let found = each(seeds(), |seed| {
        let run = waits::waited(seed, end, RangeVariants::correct())?;
        asked.add(&run.records);
        run.check()
    });
    asked.print(what);
    println!(
        "ranges: {what}: on {} seeds, least and most a seed: {:?} questions while range 0 had no \
         leader, and the joint entry {:?} ms after its answer; on {} the joiner gave its replica \
         up before the change was asked again",
        found.len(),
        spread(&found, |f| f.asked as u64),
        spread(&found, |f| f.joint_after.as_millis() as u64),
        found.iter().filter(|f| f.collected).count(),
    );
}

/// A change takes on a server that its leader's own file names, and range 0 loses its leader
/// before it says where the server is (`waits::waited`). The server catches up and the range
/// takes a write, but no joint entry goes out, and the leader asks again and again. Once range 0
/// has a leader it answers. The server then runs one round more, over that write, and the joint
/// entry and `C_new` carry its address (SHARD.md §7). On every seed.
// D-223
#[test]
fn a_change_waits_for_a_joining_servers_address_until_range_zero_has_a_leader() {
    wait_until("a change that range 0 ends the wait of", End::Answered);
}

/// The same, and the leader hands the lead over while range 0 has no leader. That ends the wait
/// and the change with it: nobody asks any more and no joint entry comes, also once range 0 has a
/// leader. The change is then asked again, of the new leader, and ends with the address. On every
/// seed.
// D-223
#[test]
fn moving_the_lead_ends_a_change_that_waits_for_an_address() {
    wait_until("a change whose leader hands the lead over", End::LeadMoved);
}

/// The pair, `LeaderTrustsItsFile`: the leader asks nobody. The joint entry and `C_new` go out
/// while range 0 has no leader, and neither carries the server's address. On every seed.
// D-223
#[test]
fn a_change_waits_for_nothing_where_the_leader_trusts_its_own_file() {
    let words = each(share(), |seed| {
        let trusts = RangeVariants::of(&[RangeVariant::LeaderTrustsItsFile]);
        waits::waited(seed, End::Answered, trusts)?.caught()
    });
    println!(
        "ranges: LeaderTrustsItsFile and a change that waits: on {} seeds: {}",
        words.len(),
        words[0]
    );
}

/// One case of `ranges::ways` on each seed, and what the runs say: every run is built, and says
/// `want` and `names`.
fn ways_of(
    run: u64,
    case: Way,
    variants: NodeVariants,
    want: &str,
    names: &str,
) -> Vec<Result<String, String>> {
    let found = sweep(run, |seed| ways::way(seed, case, variants));
    for (seed, found) in found.iter().enumerate() {
        assert!(
            found
                .as_ref()
                .is_ok_and(|said| said.starts_with(want) && said.contains(names)),
            "seed {seed}, {case:?}: {found:?}, not {want} with {names}"
        );
    }
    println!("ways, {case:?}, {variants}: {want} on {run} of {run} seeds");
    found
}

/// One case of `ranges::ways` on the correct node, on every seed. A node that lost its store gets
/// a user range back by a snapshot, which brings the range's descriptor, and never by its log. So
/// the range is never beside its right half with an older state. The run asks each time that the
/// right half's keys keep their values, that no key is left outside every range, that no two
/// ranges claim one span (#248, #372), and that the node votes in no range that it lost.
///
/// The run has to come to that: the right half is there first, where the case has one, and the
/// range itself comes back.
fn comes_back(case: Way) {
    let found = ways_of(seeds(), case, NodeVariants::correct(), "GOOD", "votes ok");
    for (seed, said) in found.iter().flatten().enumerate() {
        assert!(
            !said.contains("was held back") && said.contains("back Some("),
            "seed {seed}, {case:?}: {said}"
        );
    }
}

/// The log of the range holds old values of the right half's keys ([`Way::Values`]).
// D-225
#[test]
fn a_range_that_comes_back_puts_no_old_value_over_its_right_half() {
    comes_back(Way::Values);
}

/// A part of the log would be replayed below the split, and a snapshot brings the rest
/// ([`Way::Outside`]).
// D-225
#[test]
fn a_range_that_comes_back_leaves_no_key_outside_every_range() {
    comes_back(Way::Outside);
}

/// An earlier split in the log would give the range a descriptor over its right half
/// ([`Way::Described`]).
// D-225
#[test]
fn a_range_that_comes_back_claims_no_span_of_its_right_half() {
    comes_back(Way::Described);
}

/// The node stops after that split, and the range comes by a snapshot ([`Way::Worse`]).
// D-225
#[test]
fn a_range_that_comes_back_removes_no_key_of_its_right_half() {
    comes_back(Way::Worse);
}

/// The node starts twice more on the store that a re-seed built, before any stream, and the
/// range's leader is gone ([`Way::Later`]).
// D-225
#[test]
fn a_node_that_starts_again_on_a_new_store_votes_in_no_range_it_lost() {
    comes_back(Way::Later);
}

/// The pair, `ReseedMakesUserRanges`, the node before D-225: the log of the range writes old
/// values over the right half's keys, or leaves keys that no range holds, or gives the range a
/// descriptor over the right half, whose keys a later install then removes. On every seed.
// D-225
#[test]
fn a_range_that_comes_back_by_its_log_harms_its_right_half() {
    let replay = NodeVariants::of(&[NodeVariant::ReseedMakesUserRanges]);
    for (case, names) in [
        (Way::Values, "stale [\""),
        (Way::Outside, "extra [\""),
        (Way::Described, "\"Overlap\""),
        (Way::Worse, "missing [\""),
    ] {
        ways_of(share(), case, replay, "BAD", names);
    }
}

/// The pair, `LaterStartMakesUserRanges`: a later start on the store that a re-seed built makes
/// the user ranges as first starts, and one of them votes. `no_vote_after_a_loss` names it. The
/// node had lost its replica of that range with the store, and no start states the new one. So what
/// it applies is wrong by the clause beside check 9 as well, and both forms of that clause name the
/// same record. On every seed.
// D-225
// D-287: the clause.
#[test]
fn a_later_start_that_makes_the_user_ranges_votes_on_a_lost_store() {
    let later = NodeVariants::of(&[NodeVariant::LaterStartMakesUserRanges]);
    let found = sweep(share(), |seed| -> Result<_, String> {
        let (said, records) = ways::traced(seed, Way::Later, later)?;
        let served = invariants::AfterRemoval::default().first_wrong(&records);
        Ok((said, served, invariants::served_plainly(&records)))
    });
    for (seed, found) in found.iter().enumerate() {
        let (said, served, plainly) = found.as_ref().unwrap_or_else(|why| panic!("{why}"));
        assert!(
            said.starts_with("BAD") && said.contains("votes BROKEN"),
            "seed {seed}: {said}"
        );
        assert!(
            served.is_some() && served == plainly,
            "seed {seed}: the clause on a replica that has gone names record {served:?}, and its \
             plain form {plainly:?}"
        );
    }
    println!(
        "ways, Later, {later}: both named on {0} of {0} seeds",
        share()
    );
}
