//! The Phase 1 crash-injection property (SPEC.md §2.8) for the engine: the correct
//! engine passes every seed with every §1.3 fault on, filesystem latency and crashes
//! mid-flush and mid-compaction; the engine that acknowledges before the log is
//! caught, and so are the one that releases a memtable and its log segments before
//! the manifest names its table and the one whose compaction deletes its inputs
//! before the manifest stops naming them. The live install's crash test (Q2, D-054)
//! runs the same scenario with installs, beside the install that switches twice and
//! the span checkpoint that does not sync its tables; the range delete's and the
//! bounded seek's (D-055) beside the delete that forgets the memtables and the seek
//! that counts tombstones. The default schedule runs all four primitives. Every
//! install and range delete covers two spans or three and every install carries a
//! repair (D-068), beside the install that switches its spans one at a time, the
//! installs whose repair follows and precedes their switch, and the checkpoint that
//! copies each span at its own version.

use std::path::Path;
use std::sync::Mutex;

use ananke_env::TraceEvent;
use ananke_sim::engine::{self, Variant, WalkVariant};
use ananke_sim::wal::syncs;
use ananke_sim::{released_seeds, seeds, sweep, tally, verdict, write_trace};
use ananke_storage::wal;

/// Two runs with the same seed produce byte-identical traces.
#[test]
fn same_seed_gives_byte_identical_trace() {
    let first = engine::run(42, Variant::Correct);
    let second = engine::run(42, Variant::Correct);
    assert_eq!(first.jsonl.as_bytes(), second.jsonl.as_bytes());
}

/// The seed-42 trace is written for the studio. The default schedule runs the
/// installs of D-068, so the trace shows one: an install over two spans or more,
/// carrying a repair, made the state by one switch to the manifest it names. The
/// schedule moved with D-068; the day it no longer reaches such an install, this
/// says so rather than writing a trace without one.
// PROPOSED(D-068): the studio trace shows an install over several spans.
#[test]
fn the_seed_42_trace_is_written_for_the_studio() {
    let report = engine::run(42, Variant::Correct);
    report.check().unwrap();
    write_trace("engine-42", &report.jsonl);
    let events: Vec<&TraceEvent> = report.records.iter().map(|r| &r.event).collect();
    let switched = events.iter().enumerate().any(|(at, event)| match event {
        TraceEvent::SpanInstalled {
            manifest,
            spans,
            repair: Some(_),
            ..
        } if spans.len() > 1 => events[at..]
            .iter()
            .take_while(|e| !matches!(e, TraceEvent::NodeCrashed { .. }))
            .any(|e| matches!(e, TraceEvent::CurrentSwitched { manifest: m } if m == manifest)),
        _ => false,
    });
    assert!(
        switched,
        "the seed-42 trace shows no install over several spans with a repair switched to"
    );
}

/// The positive control: the correct engine satisfies every property on every seed,
/// and the sweep reached the states that matter.
#[test]
fn the_correct_engine_passes_every_seed() {
    let coverage = Mutex::new(Coverage::default());
    let verdicts = sweep(released_seeds(), |seed| {
        let report = engine::run(seed, Variant::Correct);
        tally(&coverage).add(&report);
        report.check().map_err(|violation| {
            write_trace(&format!("engine-{seed}"), &report.jsonl);
            format!("seed {seed}: {violation}")
        })
    });
    let coverage = coverage.into_inner().unwrap();
    eprintln!("Correct: {coverage:?}");
    if let Err(violation) = verdict(&verdicts) {
        panic!("{violation}");
    }
    coverage.assert_complete();
}

/// `schedule` on the engine that the pinned seeds were found on, whose walks enter every table and
/// whose installs ask for no round. A walk that reads less takes less time, so without this a pin is
/// another run and does not come to the situation that it is kept for.
// D-NNN
fn as_found(schedule: engine::Schedule) -> engine::Schedule {
    engine::Schedule {
        walk_variant: WalkVariant::EntersEveryTable,
        l0_after_installs: None,
        ..schedule
    }
}

/// `schedule` for the run of `seed`: on one seed in four an install asks for a round as soon as level 0
/// is over its own limit. So a crash comes on such a round, too, for which the number that a store has
/// by default is too large in a run as short as these.
// D-NNN
fn with_rounds_after_installs(seed: u64, schedule: engine::Schedule) -> engine::Schedule {
    if seed % 4 != 3 {
        return schedule;
    }
    engine::Schedule {
        l0_after_installs: Some(schedule.l0_trigger),
        ..schedule
    }
}

/// The rounds over level 0 that an install asked for: nothing but an install had put tables there
/// since the round or the flush before. And how many of them a crash or the end of the run cut off is
/// not said here, for a round is in the trace once it has written its manifest.
// D-NNN
fn rounds_after_installs(report: &engine::Report) -> u64 {
    let (mut rounds, mut by_install) = (0, false);
    for record in &report.records {
        match record.event {
            TraceEvent::SpanInstalled { .. } => by_install = true,
            TraceEvent::MemtableFlushed { .. } => by_install = false,
            TraceEvent::CompactionWritten { level: 0, .. } => {
                rounds += u64::from(by_install);
                by_install = false;
            }
            _ => {}
        }
    }
    rounds
}

/// The first nightly sweep failed here: a live read of k46 returned a value two
/// writes old. Two writes to one key acknowledged in the same group were applied by
/// their callers newer-first, the memtable rotated in between, and the older write
/// landed in the newer memtable and shadowed the newer one. Writes now apply in
/// sequence order (D-021); this seed stays in the gate so they keep doing so.
///
/// It runs the Phase 1 workload it was found in: the default schedule runs Stage A's
/// primitives beside it since D-055, which moves every seed's schedule, and this pin
/// is on the schedule it was found on, which that commit left as it was.
// PROPOSED(D-055): the pins keep the schedule they were found on.
#[test]
fn seed_420_which_the_first_nightly_found_stays_green() {
    engine::run_with(420, as_found(engine::Schedule::phase_1()), Variant::Correct)
        .check()
        .unwrap();
}

/// The first 3000-seed sweep with compaction found this: CURRENT and the two newest
/// manifests were damaged at one crash, recovery fell back to the newest readable
/// manifest, whose tables a later compaction had deleted, and the store came back
/// empty. Recovery now refuses a store whose CURRENT or manifest cannot be read, and
/// with fallback allowed uses only an older manifest whose every table is intact
/// (D-022). The seed's earlier fallbacks take a different path under that rule, so
/// the run no longer reaches the same crash; what is pinned is the rule on the seed
/// that motivated it. With fallback allowed, every fallback in the run lands on a
/// manifest with no table missing, and what it opens is what that manifest and the
/// log hold; without it, the first unreadable CURRENT refuses the store for a fault
/// and the run ends.
#[test]
fn seed_44_never_opens_empty_in_either_mode() {
    // The schedule the sweep ran with when it found the seed: level 1 eight times
    // larger than the gate's, and the Phase 1 workload, without the primitives the
    // default schedule runs since D-055.
    // PROPOSED(D-055): the pins keep the schedule they were found on.
    let schedule = engine::Schedule {
        level_base_bytes: 8192,
        ..as_found(engine::Schedule::phase_1())
    };
    let allowed = engine::run_with(44, schedule, Variant::Correct);
    allowed.check().unwrap();
    let fallbacks: Vec<&engine::Epoch> = allowed
        .epochs
        .iter()
        .filter(|e| e.recovery.fallback_from.is_some())
        .collect();
    assert!(
        !fallbacks.is_empty(),
        "the seed still exercises the fallback"
    );
    for epoch in fallbacks {
        assert!(epoch.recovery.dropped.is_empty(), "{:?}", epoch.recovery);
        assert!(
            epoch.recovery.ssts > 0
                || epoch.recovery.replayed > 0
                || epoch.recovery.flushed_seq == 0,
            "{:?}",
            epoch.recovery
        );
    }
    if let Some(refusal) = &allowed.refused {
        assert!(
            refusal.reason.contains("no manifest older than"),
            "{refusal:?}"
        );
    }
    let refusing = engine::run_with(
        44,
        engine::Schedule {
            allow_manifest_fallback: false,
            ..schedule
        },
        Variant::Correct,
    );
    refusing.check().unwrap();
    let refusal = refusing.refused.as_ref().expect("the store is refused");
    assert!(refusal.reason.contains("cannot be read"), "{refusal:?}");
    assert!(
        refusing.epochs.len() < allowed.epochs.len(),
        "refusing ends the run earlier"
    );
}

/// The nightly's ten-thousand-seed run of the seek sweep failed here (GitHub run
/// 35080746132, PR #60, HEAD 09bed88): the *correct* engine returned record 166
/// changed at epoch 3. A recovery two epochs earlier had cut segment 14 to nothing;
/// the disk lied about the sync of that cut (`FsyncLost`, legal under SPEC §1.3) and
/// the crash after it dropped the still-pending truncation, so segment 14 came back
/// whole — in front of the live segment 15 and holding numbers the log had since
/// re-issued, because a number is a position and not an identity. Recovery took the
/// resurrected copies for current, read segment 15's first record 165 as an ordinary
/// backwards gap and stopped there, destroying thirteen acknowledged and honestly
/// synced records and replaying a stale one above `flushed_seq`. A segment whose first
/// record is numbered behind the reading now supersedes what was read, because
/// segments are created in increasing number order (D-062).
///
/// The mechanism, not the green (CONTRIBUTING.md): the seed must still reach a cut to
/// nothing whose sync the disk lied about, the fix must still be seen to supersede a
/// resurrected segment — *that* one, by its numbers, segment 15 restarting the
/// numbering at 165 where the reading had reached 173 and dropping segment 14's seven
/// stale copies — and the reader that trusts the earlier segment must still fail this
/// seed with the violation it was pinned for. The day the schedule moves away from the
/// shape, the first assertions say so and the pin is upgraded.
// PROPOSED(D-062): the WAL's supersede rule.
#[test]
fn seed_3123_which_the_nightly_found_supersedes_a_resurrected_segment() {
    let schedule = as_found(engine::Schedule::seek());
    let report = engine::run_with(3123, schedule, Variant::Correct);
    report.check().unwrap();
    let events: Vec<&TraceEvent> = report.records.iter().map(|r| &r.event).collect();
    let betrayed: Vec<(u64, u64)> = syncs(&events, Path::new(engine::DIR))
        .cuts
        .iter()
        .filter(|&&(_, _, lost)| lost)
        .map(|&(segment, len, _)| (segment, len))
        .collect();
    assert!(
        betrayed.iter().any(|&(_, len)| len == 0),
        "the seed no longer cuts a segment to nothing on a sync the disk lied about: {betrayed:?}"
    );
    let superseded = report.count(|e| matches!(e, TraceEvent::WalSuperseded { .. }));
    assert!(
        superseded > 0,
        "the seed no longer meets the resurrected segment the fix supersedes"
    );
    // Which supersede, and not merely that one fired: D-062's own numbers. Segment 15,
    // the live one, restarts the numbering at 165 where the reading had reached 173,
    // dropping the seven copies read from the resurrected segment 14. A schedule that
    // shifted the seed onto some other resurrection would satisfy the count above and
    // pass; it fails here instead, and says what it found.
    let superseded_events: Vec<(u64, u64, u64, u64)> = report
        .records
        .iter()
        .filter_map(|r| match r.event {
            TraceEvent::WalSuperseded {
                segment,
                expected,
                found,
                dropped,
            } => Some((segment, expected, found, dropped)),
            _ => None,
        })
        .collect();
    assert_eq!(
        superseded_events,
        [(15, 173, 165, 7)],
        "not the supersede D-062 describes, as (segment, expected, found, dropped)"
    );
    // The pair on the seed itself: today's reader, kept as a variant, still returns
    // the stale copies and still fails the seed the way the nightly did.
    let caught = engine::run_with(
        3123,
        engine::Schedule {
            wal_variant: wal::Variant::TrustsAStaleSegment,
            ..schedule
        },
        Variant::Correct,
    );
    let violation = caught
        .check()
        .expect_err("the reader that trusts a stale segment is caught at seed 3123");
    assert!(
        violation.contains("record 166 came back changed"),
        "caught, but not with the violation the seed was pinned for: {violation}"
    );
}

/// The nightly's deep-levels run: per-level limits so small that compaction reaches
/// level 3 and below, which the gate's and CI's schedule never does with its key
/// space. Runs only when `ANANKE_DEEP_SEEDS` is set, as the nightly sets it.
#[test]
fn the_correct_engine_passes_every_seed_with_deep_levels() {
    let seeds = ananke_sim::deep_seeds();
    if seeds == 0 {
        eprintln!("ANANKE_DEEP_SEEDS is not set: skipped");
        return;
    }
    let per_seed = sweep(seeds, |seed| {
        let report = engine::run_with(seed, engine::Schedule::deep(), Variant::Correct);
        let verdict = report.check().map_err(|violation| {
            write_trace(&format!("engine-deep-{seed}"), &report.jsonl);
            format!("seed {seed}: {violation}")
        });
        let mut rounds = 0u32;
        let mut deepest = 0u8;
        for record in &report.records {
            if let TraceEvent::CompactionWritten { level, .. } = record.event {
                rounds += u32::from(level >= 2);
                deepest = deepest.max(level + 1);
            }
        }
        (verdict, rounds, deepest)
    });
    let mut rounds_at_or_below_level_2 = 0u32;
    let mut deepest = 0u8;
    let mut verdicts = Vec::with_capacity(per_seed.len());
    for (verdict, rounds, deep) in per_seed {
        rounds_at_or_below_level_2 += rounds;
        deepest = deepest.max(deep);
        verdicts.push(verdict);
    }
    if let Err(violation) = verdict(&verdicts) {
        panic!("{violation}");
    }
    eprintln!(
        "deep levels: {rounds_at_or_below_level_2} rounds from level 2 or deeper, deepest level {deepest}"
    );
    assert!(
        rounds_at_or_below_level_2 > 0,
        "no round compacted level 2 or deeper into the level below"
    );
    assert!(
        deepest >= 3,
        "compaction never reached level 3: deepest {deepest}"
    );
}

/// Q2's criterion, the stage's gate (SHARD.md §11 storage 5, §12 Stage A; D-054):
/// the live install's crash test. A task checkpoints random spans and installs each
/// over its spans a little later while the writers write every key, and every crash
/// is aimed at an install, anywhere from the moment it is asked for to past its end,
/// under the full disk fault model. Every install covers two spans or three and
/// carries a repair (D-068). After each crash every span comes back as it was or
/// every span as installed, never a mixture within a span or across them; the
/// repair is there exactly when the installed tables are; every key outside the
/// spans as it was, bar what a fault explains; and every write to a span after the
/// install is read over the installed version. The correct engine passes every
/// seed, and the sweep is seen to crash before an install's switch, after it, and
/// after writes over it; to judge installs over several spans, two of them or more
/// holding a write to judge by; and to find repairs there with their tables, and
/// absent after a crash between the replacement and the switch, the window in
/// which a repair could be in service without them. Both counters were measured
/// on the tree that made them that strict: installs judged on 20 of 20, 100 of 100
/// and 983 of 1000 seeds, repairs found absent in that window on 11 of 20, 47 of
/// 100 and 459 of 1000, so both are asserted from the gate's twenty (D-061).
// PROPOSED(D-054): the live install's crash test.
// PROPOSED(D-068): over several spans, with a repair.
#[test]
fn the_live_install_crash_test_passes_every_seed() {
    let with_rounds = Mutex::new(0u64);
    let totals = Mutex::new((
        [engine::InstallOutcomes::default(); 2],
        0u64,
        0u64,
        0u64,
        0u64,
        0u64,
    ));
    let verdicts = sweep(seeds(), |seed| {
        let schedule = with_rounds_after_installs(seed, engine::Schedule::install());
        let report = engine::run_with(seed, schedule, Variant::Correct);
        if seed % 4 == 3 && rounds_after_installs(&report) > 0 {
            *tally(&with_rounds) += 1;
        }
        {
            let mut t = tally(&totals);
            add_outcomes(&mut t.0, report.install_outcomes);
            t.1 += report.installs_started;
            t.2 += report.installs_completed;
            t.3 += report.reads_over_installs;
            t.4 += report.span_checkpoints_verified;
            t.5 += report.reads_unjudged_for_installs;
        }
        report.check().map_err(|violation| {
            write_trace(&format!("engine-install-{seed}"), &report.jsonl);
            format!("seed {seed}: {violation}")
        })
    });
    let ([outcomes, seeds_with], started, completed, reads_over, verified, unjudged) =
        totals.into_inner().unwrap();
    let with_rounds = with_rounds.into_inner().unwrap();
    eprintln!("an install asked for a round on {with_rounds} seeds");
    assert!(with_rounds > 0, "no round came after an install");
    eprintln!(
        "live install, Correct: {started} installs asked for, {completed} resolved, {reads_over} live reads over an install, {verified} span checkpoints verified, {unjudged} reads left unjudged while an install ran; after the crashes: {outcomes:?}; seeds with one or more of each: {seeds_with:?}"
    );
    if let Err(violation) = verdict(&verdicts) {
        panic!("{violation}");
    }
    assert_install_windows(&outcomes, "an install");
    assert!(verified > 0, "no span checkpoint was opened after a crash");
    assert!(
        reads_over > 0,
        "no live read of a key written after an install: {outcomes:?}"
    );
    // PROPOSED(D-068): the spans' agreement and the repair, judged both ways.
    assert!(
        outcomes.spans_judged > 0,
        "no install over several spans, two of them holding a write, was judged after a crash: {outcomes:?}"
    );
    assert!(
        outcomes.repairs_present > 0,
        "no install in force after a crash had its repair checked there: {outcomes:?}"
    );
    assert!(
        outcomes.repairs_absent > 0,
        "no install left out by a crash between its replacement and its switch had its repair checked absent: {outcomes:?}"
    );
}

/// Adds one run's install outcomes to a sweep's: the counts, and the seeds that saw
/// one or more of each, which is the rate D-061's rule reads.
fn add_outcomes(totals: &mut [engine::InstallOutcomes; 2], o: engine::InstallOutcomes) {
    add_counts(&mut totals[0], o);
    let seen = |n: u64| u64::from(n > 0);
    add_counts(
        &mut totals[1],
        engine::InstallOutcomes {
            aimed: seen(o.aimed),
            kept: seen(o.kept),
            crashed_after_switch: seen(o.crashed_after_switch),
            crashed_before_record_durable: seen(o.crashed_before_record_durable),
            crashed_between_replacement_and_switch: seen(o.crashed_between_replacement_and_switch),
            crashed_otherwise_before_switch: seen(o.crashed_otherwise_before_switch),
            lost_to_a_fault: seen(o.lost_to_a_fault),
            keys_written_after: seen(o.keys_written_after),
            spans_judged: seen(o.spans_judged),
            repairs_present: seen(o.repairs_present),
            repairs_absent: seen(o.repairs_absent),
        },
    );
}

/// Adds one set of install outcomes to another.
fn add_counts(total: &mut engine::InstallOutcomes, o: engine::InstallOutcomes) {
    total.aimed += o.aimed;
    total.kept += o.kept;
    total.crashed_after_switch += o.crashed_after_switch;
    total.crashed_before_record_durable += o.crashed_before_record_durable;
    total.crashed_between_replacement_and_switch += o.crashed_between_replacement_and_switch;
    total.crashed_otherwise_before_switch += o.crashed_otherwise_before_switch;
    total.lost_to_a_fault += o.lost_to_a_fault;
    total.keys_written_after += o.keys_written_after;
    total.spans_judged += o.spans_judged;
    total.repairs_present += o.repairs_present;
    total.repairs_absent += o.repairs_absent;
}

/// The windows an install's crash test must have crashed in (D-054): aimed at all,
/// between its replacement and its switch, which is the one-switch rule's window,
/// after the switch before the install resolved, and with writes over it checked.
// PROPOSED(D-054): the live install's crash test.
fn assert_install_windows(outcomes: &engine::InstallOutcomes, what: &str) {
    assert!(outcomes.aimed > 0, "no crash was aimed at {what}");
    assert!(
        outcomes.crashed_between_replacement_and_switch > 0,
        "no crash landed between {what}'s replacement and its switch: {outcomes:?}"
    );
    assert!(
        outcomes.crashed_after_switch > 0,
        "no crash landed after {what}'s switch before it resolved: {outcomes:?}"
    );
    assert!(
        outcomes.keys_written_after > 0,
        "no key written after {what} was checked after a crash: {outcomes:?}"
    );
}

/// The install's known-buggy engine beside it (CONTRIBUTING.md's pair rule; D-054): the
/// install that takes the span's keys out with one manifest switch and puts the
/// installed tables in with a second is caught by the same crash test, on some seed
/// at every tier, and the rate is printed.
// PROPOSED(D-054): the live install's crash test.
#[test]
fn an_install_in_two_switches_is_caught() {
    let caught: Vec<String> = sweep(seeds(), |seed| {
        engine::run_with(
            seed,
            engine::Schedule::install(),
            Variant::InstallInTwoSwitches,
        )
        .check()
        .err()
    })
    .into_iter()
    .flatten()
    .collect();
    eprintln!(
        "InstallInTwoSwitches: caught on {} of {} seeds, first: {}",
        caught.len(),
        seeds(),
        caught.first().map_or("", String::as_str)
    );
    assert!(!caught.is_empty(), "InstallInTwoSwitches was never caught");
}

/// The range delete's crash test (D-055): a task deletes a random span now and then
/// while the writers write every key, and every crash is aimed at a delete, under
/// the full disk fault model. After each crash the span comes back as it was or
/// empty, never a mixture, with every other key as the oracle says and every write
/// after the delete read over it. The correct engine passes every seed, and the
/// sweep is seen to crash before a delete's switch and after it.
// PROPOSED(D-055): the range delete's crash test.
#[test]
fn the_range_delete_crash_test_passes_every_seed() {
    let with_rounds = Mutex::new(0u64);
    let totals = Mutex::new(([engine::InstallOutcomes::default(); 2], 0u64, 0u64, 0u64));
    let verdicts = sweep(seeds(), |seed| {
        let schedule = with_rounds_after_installs(seed, engine::Schedule::range_delete());
        let report = engine::run_with(seed, schedule, Variant::Correct);
        if seed % 4 == 3 && rounds_after_installs(&report) > 0 {
            *tally(&with_rounds) += 1;
        }
        {
            let mut t = tally(&totals);
            add_outcomes(&mut t.0, report.install_outcomes);
            t.1 += report.deletes_started;
            t.2 += report.installs_completed;
            t.3 += report.reads_unjudged_for_installs;
        }
        report.check().map_err(|violation| {
            write_trace(&format!("engine-range-delete-{seed}"), &report.jsonl);
            format!("seed {seed}: {violation}")
        })
    });
    let ([outcomes, seeds_with], started, completed, unjudged) = totals.into_inner().unwrap();
    let with_rounds = with_rounds.into_inner().unwrap();
    eprintln!("a range delete asked for a round on {with_rounds} seeds");
    assert!(with_rounds > 0, "no round came after a range delete");
    eprintln!(
        "range delete, Correct: {started} deletes asked for, {completed} resolved, {unjudged} reads left unjudged while a delete ran; after the crashes: {outcomes:?}; seeds with one or more of each: {seeds_with:?}"
    );
    if let Err(violation) = verdict(&verdicts) {
        panic!("{violation}");
    }
    assert_install_windows(&outcomes, "a delete");
    // PROPOSED(D-068): every delete covers several spans, judged as one, and is
    // counted when two of them or more held a write older than it: on 19 of 20, 91
    // of 100 and 965 of 1000 seeds when this was made that strict, so from the
    // gate's twenty (D-061).
    assert!(
        outcomes.spans_judged > 0,
        "no delete over several spans, two of them holding a write, was judged after a crash: {outcomes:?}"
    );
}

/// The range delete's known-buggy engine beside it (D-055): a delete that takes the
/// span's writes out of the tables but leaves the memtables unflushed and the
/// manifest's `flushed_seq` where it was, so the span's writes in a memtable stay
/// readable and come back, is caught by the same crash test on some seed at every
/// tier, and the rate is printed.
// PROPOSED(D-055): the range delete's crash test.
#[test]
fn a_range_delete_that_skips_the_memtables_is_caught() {
    let caught: Vec<String> = sweep(high_rate_share(), |seed| {
        engine::run_with(
            seed,
            engine::Schedule::range_delete(),
            Variant::RangeDeleteSkipsMemtables,
        )
        .check()
        .err()
    })
    .into_iter()
    .flatten()
    .collect();
    eprintln!(
        "RangeDeleteSkipsMemtables: caught on {} of {} seeds, first: {}",
        caught.len(),
        high_rate_share(),
        caught.first().map_or("", String::as_str)
    );
    assert!(
        !caught.is_empty(),
        "RangeDeleteSkipsMemtables was never caught"
    );
}

/// The bounded seek's crash test (D-055): half the readers' scans are seeks of one
/// to six keys at a snapshot, which must be the first keys the model holds in the
/// range, and every recovery is walked by seeks of three keys at a time, which must
/// be the model's state. The correct engine passes every seed, and the sweep is seen
/// to make seeks that stop at their limit and walks after a crash.
// PROPOSED(D-055): the bounded seek's crash test.
#[test]
fn the_seek_crash_test_passes_every_seed() {
    let totals = Mutex::new((0u64, 0u64, 0u64));
    let verdicts = sweep(seeds(), |seed| {
        let report = engine::run_with(seed, engine::Schedule::seek(), Variant::Correct);
        {
            let mut t = tally(&totals);
            t.0 += report.seeks.0;
            t.1 += report.seeks.1;
            t.2 += report.recovery_seeks;
        }
        report.check().map_err(|violation| {
            write_trace(&format!("engine-seek-{seed}"), &report.jsonl);
            format!("seed {seed}: {violation}")
        })
    });
    let (seeks, limited, walks) = totals.into_inner().unwrap();
    eprintln!(
        "seek, Correct: {seeks} live seeks, {limited} of them stopped at their limit, {walks} seeks walking a recovered engine"
    );
    if let Err(violation) = verdict(&verdicts) {
        panic!("{violation}");
    }
    assert!(limited > 0, "no seek stopped at its limit");
    assert!(walks > 0, "no recovered engine was walked by seeks");
}

/// The bounded seek's known-buggy engine beside it (D-055): a seek that counts a
/// deleted key against its limit returns fewer keys than the range holds, and is
/// caught by the same crash test on some seed at every tier.
// PROPOSED(D-055): the bounded seek's crash test.
#[test]
fn a_seek_that_counts_tombstones_is_caught() {
    let caught: Vec<String> = sweep(high_rate_share(), |seed| {
        engine::run_with(
            seed,
            engine::Schedule::seek(),
            Variant::SeekCountsTombstones,
        )
        .check()
        .err()
    })
    .into_iter()
    .flatten()
    .collect();
    eprintln!(
        "SeekCountsTombstones: caught on {} of {} seeds, first: {}",
        caught.len(),
        high_rate_share(),
        caught.first().map_or("", String::as_str)
    );
    assert!(!caught.is_empty(), "SeekCountsTombstones was never caught");
}

/// The default schedule, and each recovery walked over 240 ranges of keys as well.
fn walked(walk_variant: WalkVariant) -> engine::Schedule {
    engine::Schedule {
        ranges: true,
        walk_variant,
        ..engine::Schedule::default()
    }
}

/// A walk over a range answers with that part of the whole walk, value for value and number for
/// number, after every recovery of a run with deletes, installs, range deletes and compactions.
/// So it does where it leaves out the tables that lie outside the range, and where it enters
/// every table, as before D-NNN.
// D-NNN
#[test]
fn a_walk_over_a_range_is_that_part_of_the_whole_walk() {
    for walk_variant in [WalkVariant::Correct, WalkVariant::EntersEveryTable] {
        let totals = Mutex::new((Coverage::default(), 0, 0));
        let verdicts = sweep(seeds(), |seed| {
            let report = engine::run_with(seed, walked(walk_variant), Variant::Correct);
            {
                let mut t = tally(&totals);
                t.0.add(&report);
                t.1 += report.range_walks.0;
                t.2 += report.range_walks.1;
            }
            report.check().map_err(|violation| {
                write_trace(&format!("engine-ranges-{seed}"), &report.jsonl);
                format!("{walk_variant:?}, seed {seed}: {violation}")
            })
        });
        let (coverage, walks, outside) = totals.into_inner().unwrap();
        eprintln!("{walk_variant:?}: {walks} walks over a range, {outside} tables outside one");
        if let Err(violation) = verdict(&verdicts) {
            panic!("{violation}");
        }
        coverage.assert_complete();
        // The tables of this small key space reach over most of it. Over 1,000 seeds one walk in ten
        // had a table to leave out.
        assert!(
            outside * 20 > walks,
            "{outside} tables lay outside the range of one of {walks} walks"
        );
    }
}

/// The table writer's assertion (`SstWriter::add`), which a kept number trips, and a walk out of order.
const ORDER: &str = "SSTable writes must be added in internal-key order";

/// Three wrong bounds beside it. A walk that leaves out a table whose last key is the first that it
/// asks for misses that key: the walks of a recovery say so in their own words. One that enters a
/// table at its last key gives what the table holds before that too late. A copy of a span is such a
/// walk, and the table writer refuses what comes out of order, on every seed of this test before a
/// recovery's walk could say it. The read of one key that leaves out the table of level 0 whose last
/// key it is answers with an older write or with none: the reads beside the writers hear of it, and
/// so does the read of every key after a recovery.
// D-NNN
#[test]
fn a_read_with_a_wrong_bound_of_a_table_is_caught() {
    for (walk_variant, words) in [
        (WalkVariant::LeavesOutLastKey, ["a walk from "].as_slice()),
        (WalkVariant::EntersAtLastKey, &["a walk from ", ORDER]),
        (
            WalkVariant::GetLeavesOutLastKey,
            &["live read of ", ", key "],
        ),
    ] {
        let caught: Vec<String> = sweep(high_rate_share(), |seed| {
            let run = || engine::run_with(seed, walked(walk_variant), Variant::Correct);
            match std::panic::catch_unwind(|| run().check().err()) {
                Ok(violation) => violation,
                // A copy of a span writes what its walk gives, and the writer refuses it out of order.
                Err(payload) if payload.downcast_ref::<&str>() == Some(&ORDER) => {
                    Some(ORDER.into())
                }
                Err(payload) => std::panic::resume_unwind(payload),
            }
        })
        .into_iter()
        .flatten()
        .collect();
        let by_its_read = caught
            .iter()
            .filter(|why| words.iter().any(|words| why.contains(words)))
            .count();
        eprintln!(
            "{walk_variant:?}: caught on {} of {} seeds, {by_its_read} of them by such a read, first: {}",
            caught.len(),
            high_rate_share(),
            caught.first().map_or("", String::as_str)
        );
        assert!(by_its_read > 0, "{walk_variant:?}: no such read was wrong");
    }
}

/// The install that keeps its source's sequence numbers beside the same crash test
/// (D-054): half the installs take their source from a store further along than
/// the live engine, so a kept number hides the writes that follow the install, and
/// the oracle checks that every installed table the manifest in force lists carries
/// the install's own number. Caught on some seed at every tier, and the rate is
/// printed.
///
/// A kept number can also equal the number of a later local write of the same key,
/// and two writes under one internal key stop the variant's next compaction at the
/// table writer's order assertion: the engine itself refuses the state the bug
/// made. Such a seed counts as caught, apart from the oracle's catches, and only a
/// panic with that assertion's message does: any other panic fails the test. The
/// oracle's own catches are asserted non-empty.
///
/// And at least one of them is the installed-table number check itself, not merely some
/// key reading wrong. Q2's criterion is that the installed numbers are above the live
/// engine's, and the check that states it is the only thing that says so: with it taken
/// out the variant is still caught on 92 of the thousand-seed tier's hundred-seed share
/// against 98, by the state check noticing a key read wrong, and non-emptiness cannot
/// tell the two apart. Asserting a catch by the check's own words keeps the criterion
/// the thing that catches this variant.
// PROPOSED(D-054): the installed sequence numbers are the install's.
#[test]
fn an_install_that_keeps_its_sources_numbers_is_caught() {
    enum Catch {
        Oracle(String),
        Order,
    }
    let outcomes: Vec<Option<Catch>> = sweep(high_rate_share(), |seed| {
        let run = std::panic::catch_unwind(|| {
            engine::run_with(
                seed,
                engine::Schedule::install(),
                Variant::InstallKeepsSourceNumbers,
            )
            .check()
            .err()
        });
        match run {
            Ok(violation) => violation.map(Catch::Oracle),
            Err(payload) => {
                let message = payload
                    .downcast_ref::<&str>()
                    .copied()
                    .or_else(|| payload.downcast_ref::<String>().map(String::as_str));
                if message == Some(ORDER) {
                    Some(Catch::Order)
                } else {
                    std::panic::resume_unwind(payload)
                }
            }
        }
    });
    let oracle: Vec<&str> = outcomes
        .iter()
        .filter_map(|o| match o {
            Some(Catch::Oracle(v)) => Some(v.as_str()),
            _ => None,
        })
        .collect();
    let order = outcomes
        .iter()
        .filter(|o| matches!(o, Some(Catch::Order)))
        .count();
    eprintln!(
        "InstallKeepsSourceNumbers: caught on {} of {} seeds by the oracle and {order} by the table writer's order assertion, first: {}",
        oracle.len(),
        high_rate_share(),
        oracle.first().copied().unwrap_or("")
    );
    assert!(
        !oracle.is_empty(),
        "the oracle never caught InstallKeepsSourceNumbers"
    );
    // PROPOSED(D-054): the installed sequence numbers are the install's — the check
    // itself, not a key that happens to read wrong once the numbers are kept.
    assert!(
        oracle
            .iter()
            .any(|violation| violation.contains("not the install's number")),
        "no seed was caught by the installed tables' own numbers; every catch is a state \
         mismatch, so Q2's criterion is not what caught the variant: {oracle:?}"
    );
}

/// Runs `variant` on the live install's schedule over `seeds` seeds: the catches,
/// and their rate printed with the first.
// PROPOSED(D-068): several spans and the receiver's repair, in one manifest switch.
fn caught_on_the_install_schedule(variant: Variant, seeds: u64) -> Vec<String> {
    let caught: Vec<String> = sweep(seeds, |seed| {
        engine::run_with(seed, engine::Schedule::install(), variant)
            .check()
            .err()
    })
    .into_iter()
    .flatten()
    .collect();
    eprintln!(
        "{variant:?}: caught on {} of {seeds} seeds, first: {}",
        caught.len(),
        caught.first().map_or("", String::as_str)
    );
    caught
}

/// The catches among `caught` made by the check whose words are `by`, printed.
fn caught_by<'a>(variant: Variant, caught: &'a [String], by: &str, check: &str) -> Vec<&'a str> {
    let by: Vec<&str> = caught
        .iter()
        .map(String::as_str)
        .filter(|v| v.contains(by))
        .collect();
    eprintln!("{variant:?}: {} of those caught by {check}", by.len());
    by
}

/// An install over two spans or three that switches them one at a time leaves the
/// earlier spans installed and the later as they were when a crash falls between
/// its switches, and the crash test names that mixture across the spans (D-068).
/// Caught on some seed at every tier, and by the spans' agreement itself, not only
/// by a key that reads wrong after it. Measured before this was written, on the
/// share it runs: 18 of 20, 90 of 100 and 922 of 1000, every catch the agreement's;
/// with the agreement by the trace taken out, the agreement by what the tables hold
/// still makes 76 of the hundred's 89.
// PROPOSED(D-068): several spans in one manifest switch.
#[test]
fn an_install_that_switches_one_span_at_a_time_is_caught() {
    let caught = caught_on_the_install_schedule(Variant::InstallSwitchPerSpan, high_rate_share());
    let agreement = caught_by(
        Variant::InstallSwitchPerSpan,
        &caught,
        "a mixture across its spans",
        "the spans' agreement",
    );
    assert!(!caught.is_empty(), "InstallSwitchPerSpan was never caught");
    assert!(
        !agreement.is_empty(),
        "no catch of InstallSwitchPerSpan was the spans' agreement: {caught:?}"
    );
}

/// An install that puts its repair in with a switch after its own leaves the
/// installed tables without the receiver's own writes when a crash falls between
/// the two, and the crash test says so (D-068). Caught on some seed of the high-rate
/// share at every tier, and by the repair's own check. Measured before this was
/// written: 16 of 20, 61 of 100 and 616 of 1000, every catch the repair's check, so a
/// share of twenty catches none with probability about 0.38^20, 5e-9.
// PROPOSED(D-068): the repair is carried in the install's own switch.
#[test]
fn an_install_whose_repair_follows_its_switch_is_caught() {
    let caught = caught_on_the_install_schedule(Variant::RepairAfterSwitch, high_rate_share());
    let repair = caught_by(
        Variant::RepairAfterSwitch,
        &caught,
        "without their repair",
        "the repair's own check",
    );
    assert!(!caught.is_empty(), "RepairAfterSwitch was never caught");
    assert!(
        !repair.is_empty(),
        "no catch of RepairAfterSwitch was the repair's own check: {caught:?}"
    );
}

/// The other half of the repair's pair: an install that puts its repair in with a
/// switch before its own leaves the repair without its tables, the receiver's
/// writes over the spans as they were, when a crash falls between the two, and the
/// crash test says so (D-068). Caught on some seed of the high-rate share at every
/// tier, and by the repair's own check, whose words are "a repair without its
/// tables". Measured before this was written, on the share it runs: 14 of 20, 52 of
/// 100 and 529 of 1000, every catch that check's, so a share of twenty catches none
/// with probability about 0.471^20, 2.9e-7.
// PROPOSED(D-068): the repair is carried in the install's own switch.
#[test]
fn an_install_whose_repair_precedes_its_switch_is_caught() {
    let caught = caught_on_the_install_schedule(Variant::RepairBeforeSwitch, high_rate_share());
    let repair = caught_by(
        Variant::RepairBeforeSwitch,
        &caught,
        "a repair without its tables",
        "the repair's own check",
    );
    assert!(!caught.is_empty(), "RepairBeforeSwitch was never caught");
    assert!(
        !repair.is_empty(),
        "no catch of RepairBeforeSwitch was the repair's own check: {caught:?}"
    );
}

/// A checkpoint of several spans that copies each at the version applied when it
/// reaches it holds a write applied between two spans' copies in one and not the
/// other. The checkpoint, opened fresh after the next crash, disagrees with the
/// model at the version it names, and an install from it installs what no version
/// held (D-068). Caught on some seed of the high-rate share at every tier, and by the
/// checkpoint's own check. Measured before this was written: 9 of 20, 47 of 100 and
/// 468 of 1000, the checkpoint's check 4, 25 and 324 of them, so a share of twenty
/// sees no catch by that check with probability about 0.676^20, 4.0e-4, by D-061's
/// method on the thousand's rate; the gate's own 4 of 20, the more pessimistic
/// reading, gives 0.8^20, 1.2e-2.
// PROPOSED(D-068): the checkpoint of several spans, at one version.
#[test]
fn a_checkpoint_that_copies_each_span_at_its_own_version_is_caught() {
    let caught =
        caught_on_the_install_schedule(Variant::CheckpointVersionPerSpan, high_rate_share());
    let checkpoint = caught_by(
        Variant::CheckpointVersionPerSpan,
        &caught,
        "checkpoint /stage/",
        "the span checkpoint's check",
    );
    assert!(
        !caught.is_empty(),
        "CheckpointVersionPerSpan was never caught"
    );
    assert!(
        !checkpoint.is_empty(),
        "no catch of CheckpointVersionPerSpan was the span checkpoint's check: {caught:?}"
    );
}

/// The seeds a variant caught on at least four seeds in five runs: a tenth of the
/// tier, and never fewer than twenty or the tier itself. At those rates a share of
/// twenty still expects sixteen catches or more, and a premerge share of a hundred
/// eighty or more, while the engine binary's cost stays near what the sweep's other
/// tests make it. D-068 runs three of its variants on the share too, below four in
/// five but far above D-061's 5 %: `RepairAfterSwitch`, `RepairBeforeSwitch` and
/// `CheckpointVersionPerSpan`, whose catch by their own checks a share of twenty
/// misses with probability about 4e-4 at most on their thousand-seed rates, so that
/// the premerge stays near the quarter of an hour D-040 set. That goes past D-055's
/// four in five, and the owner decided it on 2026-09-20 (D-068, *Decided*): the
/// three stay on the share, with no independent hundred-seed evidence, revisited
/// if the engine sweep gets cheaper.
// PROPOSED(D-055): the high-rate variants run a share of the seeds.
// D-068 (decided): and three of D-068's, for the premerge's time.
fn high_rate_share() -> u64 {
    (seeds() / 10).max(seeds().min(20))
}

/// The span checkpoint's known-buggy engine beside the same crash test (D-054): a
/// checkpoint of a span whose tables are not synced before the manifest and
/// `CURRENT` that name them is caught when a crash leaves one of them short and
/// the checkpoint is opened fresh after it, on some seed at every tier.
// PROPOSED(D-054): the checkpoint of a span, which the live install installs from.
#[test]
fn a_span_checkpoint_without_syncs_is_caught() {
    let caught: Vec<String> = sweep(high_rate_share(), |seed| {
        engine::run_with(
            seed,
            engine::Schedule::install(),
            Variant::SpanCheckpointUnsynced,
        )
        .check()
        .err()
    })
    .into_iter()
    .flatten()
    .collect();
    eprintln!(
        "SpanCheckpointUnsynced: caught on {} of {} seeds, first: {}",
        caught.len(),
        high_rate_share(),
        caught.first().map_or("", String::as_str)
    );
    assert!(
        !caught.is_empty(),
        "SpanCheckpointUnsynced was never caught"
    );
}

/// A crash with nothing else wrong tears records that no sync covered, and never one that a
/// manifest names as flushed: the store opens after every crash, and holds what was synced. The
/// engine whose flush does not ask the log for a sync loses the whole store to a crash alone.
// D-266
#[test]
fn a_crash_alone_never_costs_a_store() {
    let runs = sweep(seeds(), |seed| {
        let run = engine::run_crash_alone(seed, Variant::Correct, wal::Variant::Correct);
        (run.check(), run.torn())
    });
    let torn = runs.iter().filter(|(_, torn)| *torn > 0).count();
    println!(
        "a crash tore a record of the log on {torn} of {} seeds",
        seeds()
    );
    let verdicts: Vec<_> = runs.into_iter().map(|(checked, _)| checked).collect();
    if let Err(violation) = verdict(&verdicts) {
        panic!("{violation}");
    }
    assert!(torn > 0);
}

/// Why the store was refused on each seed of [`engine::run_crash_alone`] on which it was, and that
/// this is so on one seed in `one_in` at least.
fn refused_after_a_crash_alone(
    variant: Variant,
    wal_variant: wal::Variant,
    one_in: u64,
) -> Vec<String> {
    let refused: Vec<String> = sweep(seeds(), |seed| {
        engine::run_crash_alone(seed, variant, wal_variant).refused
    })
    .into_iter()
    .flatten()
    .collect();
    let (of, count) = (seeds(), refused.len() as u64);
    let first = refused.first();
    println!("{variant:?} {wal_variant:?}: refused on {count} of {of} seeds: {first:?}");
    assert!(count >= of / one_in, "refused on {count} of {of} seeds");
    refused
}

/// The first half of the pair of the test above. A flush that does not ask the log has its manifest
/// name a record that the crash can still tear. The store was refused on 386 of 1,000 seeds, on 42
/// of 100 and on 12 of 20.
// D-266
#[test]
fn a_flush_ahead_of_the_log_costs_a_store_at_a_crash_alone() {
    let variant = Variant::FlushAheadOfTheLog;
    refused_after_a_crash_alone(variant, wal::Variant::Correct, 8);
}

/// The second half. A log that takes any torn first record for damage refuses the write that the
/// crash cut short. The store was refused on 96 of 1,000 seeds and on 6 of 100. That is too few to
/// ask for one in 20 seeds (D-061).
// D-266
#[test]
fn a_torn_first_record_taken_for_damage_costs_a_store_at_a_crash_alone() {
    let log = wal::Variant::TornFirstRecordIsDamage;
    let refused = refused_after_a_crash_alone(Variant::Correct, log, 40);
    let first = |why: &String| why.contains("offset 0 (torn-record)");
    assert!(refused.iter().all(first), "{refused:?}");
}

/// A process that is killed leaves in the machine's memory what it had not synced. The next one
/// goes by it, acknowledges more and dies with the machine: every write that was synced is there,
/// and no open removed a file before the disk had what it went by.
// D-275
#[test]
fn a_kill_and_then_a_crash_never_cost_an_acknowledged_write() {
    let runs = sweep(seeds(), |seed| {
        let run = engine::run_killed(seed, Variant::Correct, wal::Variant::Correct);
        (run.check(), run.torn())
    });
    let torn = runs.iter().filter(|(_, torn)| *torn > 0).count();
    println!("a crash tore the log on {torn} of {} seeds", seeds());
    let verdicts: Vec<_> = runs.into_iter().map(|(checked, _)| checked).collect();
    if let Err(violation) = verdict(&verdicts) {
        panic!("{violation}");
    }
    assert!(torn > 0);
}

/// What went wrong on each seed of [`engine::run_killed`] on which something did, and that this is
/// so on one seed in `one_in` at least.
fn caught_after_a_kill(variant: Variant, wal_variant: wal::Variant, one_in: u64) -> Vec<String> {
    let caught: Vec<String> = sweep(seeds(), |seed| {
        let run = engine::run_killed(seed, variant, wal_variant);
        run.check().err()
    })
    .into_iter()
    .flatten()
    .collect();
    let (of, count) = (seeds(), caught.len() as u64);
    let first = caught.first();
    println!("{variant:?} {wal_variant:?}: caught on {count} of {of} seeds: {first:?}");
    assert!(count >= of / one_in, "caught on {count} of {of} seeds");
    caught
}

/// The log's half of the pair of the test above: an open that does not sync the last segment
/// that it reads.
// D-275
#[test]
fn an_open_that_trusts_the_memory_loses_acknowledged_writes_after_a_kill() {
    caught_after_a_kill(Variant::Correct, wal::Variant::OpenTrustsTheMemory, 40);
}

/// The directory's half: an open that goes by a `CURRENT` whose rename is not on the disk yet.
// D-275
#[test]
fn an_open_that_trusts_its_directory_removes_files_too_early() {
    let caught = caught_after_a_kill(
        Variant::OpenTrustsItsDirectory,
        wal::Variant::Correct,
        1_000,
    );
    let too_early = |why: &String| why.contains("removed a file while");
    assert!(caught.iter().all(too_early), "{caught:?}");
}

/// The negative controls: each known bug is caught on some seed.
fn is_caught(variant: Variant) {
    let caught: Vec<String> = sweep(released_seeds(), |seed| {
        engine::run(seed, variant)
            .check()
            .err()
            .map(|v| v.to_string())
    })
    .into_iter()
    .flatten()
    .collect();
    eprintln!(
        "{variant:?}: caught on {} of {} seeds, first: {}",
        caught.len(),
        released_seeds(),
        caught.first().map_or("", String::as_str)
    );
    assert!(!caught.is_empty(), "{variant:?} was never caught");
}

#[test]
fn an_engine_that_acknowledges_before_the_log_is_caught() {
    is_caught(Variant::NoWalBeforeMemtable);
}

#[test]
fn an_engine_that_releases_a_memtable_before_the_manifest_is_caught() {
    is_caught(Variant::ReleaseBeforeManifest);
}

#[test]
fn a_compaction_that_deletes_its_inputs_before_the_manifest_is_caught() {
    is_caught(Variant::DeleteBeforeManifest);
}

/// What the correct engine's sweep saw.
#[derive(Debug, Default)]
struct Coverage {
    seeds: u64,
    epochs: u32,
    ops: usize,
    reads: u64,
    scans: u64,
    rotations: u32,
    flushes: u32,
    crashes_mid_flush: u32,
    recoveries_with_records: u32,
    excused: u32,
    lost_fsyncs: u32,
    bit_rot: u32,
    torn_writes: u32,
    tables_written: u32,
    segments_deleted: u32,
    orphans_removed: u32,
    tables_dropped: u32,
    manifest_fallbacks: u32,
    head_gaps: u32,
    flusher_failures: u32,
    refusals: u32,
    batches: u64,
    unsynced_writes: u64,
    checkpoints_verified: u64,
    checkpoints_damaged: u64,
    compactions: u32,
    compactions_below_level_0: u32,
    tables_deleted: u32,
    versions_dropped: u64,
    tombstones_dropped: u64,
    crashes_mid_compaction: u32,
    installs: u64,
    range_deletes: u64,
    span_checkpoints: u64,
    seeks: u64,
    recovery_seeks: u64,
}

impl Coverage {
    fn add(&mut self, report: &engine::Report) {
        self.seeds += 1;
        self.epochs += report.epochs.len() as u32;
        self.ops += report
            .epochs
            .iter()
            .map(|e| e.appended - e.base)
            .sum::<usize>();
        self.reads += report.reads;
        self.scans += report.scans;
        self.rotations += report
            .records
            .iter()
            .filter(|r| matches!(r.event, TraceEvent::MemtableRotated { .. }))
            .count() as u32;
        self.flushes += report
            .records
            .iter()
            .filter(|r| matches!(r.event, TraceEvent::MemtableFlushed { .. }))
            .count() as u32;
        self.crashes_mid_flush += report.epochs.iter().filter(|e| e.mid_flush > 0).count() as u32;
        self.recoveries_with_records += report
            .epochs
            .iter()
            .filter(|e| e.recovery.replayed > 0)
            .count() as u32;
        self.excused += report.epochs.iter().filter(|e| e.excuse.is_some()).count() as u32;
        self.lost_fsyncs += u32::from(report.has(|e| matches!(e, TraceEvent::FsyncLost { .. })));
        self.bit_rot += u32::from(report.has(|e| matches!(e, TraceEvent::BlockRotted { .. })));
        self.torn_writes += u32::from(report.has(|e| matches!(e, TraceEvent::WriteTorn { .. })));
        self.tables_written += report.count(|e| matches!(e, TraceEvent::SstWritten { .. })) as u32;
        self.segments_deleted +=
            report.count(|e| matches!(e, TraceEvent::WalSegmentDeleted { .. })) as u32;
        self.orphans_removed +=
            report.count(|e| matches!(e, TraceEvent::OrphanRemoved { .. })) as u32;
        self.tables_dropped += report
            .epochs
            .iter()
            .map(|e| e.recovery.dropped.len() as u32)
            .sum::<u32>();
        self.manifest_fallbacks += report
            .epochs
            .iter()
            .filter(|e| e.recovery.fallback_from.is_some())
            .count() as u32;
        self.flusher_failures +=
            report.count(|e| matches!(e, TraceEvent::FlusherFailed { .. })) as u32;
        self.refusals += u32::from(report.refused.is_some());
        self.batches += report.batches;
        self.unsynced_writes += report.unsynced;
        self.checkpoints_verified += report.checkpoints_verified;
        self.checkpoints_damaged += report.checkpoints_damaged;
        self.compactions +=
            report.count(|e| matches!(e, TraceEvent::CompactionWritten { .. })) as u32;
        self.compactions_below_level_0 += report
            .count(|e| matches!(e, TraceEvent::CompactionWritten { level, .. } if *level > 0))
            as u32;
        self.tables_deleted += report.count(|e| matches!(e, TraceEvent::SstDeleted { .. })) as u32;
        for record in &report.records {
            if let TraceEvent::CompactionWritten {
                dropped_versions,
                dropped_tombstones,
                ..
            } = record.event
            {
                self.versions_dropped += dropped_versions;
                self.tombstones_dropped += dropped_tombstones;
            }
        }
        // A crash inside a compaction: an output written for a deeper level, and the
        // next crash before any manifest was switched to.
        let mut pending = false;
        for record in &report.records {
            match record.event {
                TraceEvent::SstWritten { level, .. } if level > 0 => pending = true,
                TraceEvent::CurrentSwitched { .. } => pending = false,
                TraceEvent::NodeCrashed { .. } => {
                    self.crashes_mid_compaction += u32::from(pending);
                    pending = false;
                }
                _ => {}
            }
        }
        self.head_gaps += report
            .epochs
            .iter()
            .filter(|e| e.recovery.wal.head_gap.is_some())
            .count() as u32;
        self.installs += report.installs_started - report.deletes_started;
        self.range_deletes += report.deletes_started;
        self.span_checkpoints += report.span_checkpoints;
        self.seeks += report.seeks.0;
        self.recovery_seeks += report.recovery_seeks;
    }

    fn assert_complete(&self) {
        for (what, seen) in [
            ("live reads", u32::try_from(self.reads).unwrap_or(u32::MAX)),
            (
                "scans at a snapshot",
                u32::try_from(self.scans).unwrap_or(u32::MAX),
            ),
            ("memtable rotations", self.rotations),
            ("memtable flushes", self.flushes),
            ("crashes with a memtable mid-flush", self.crashes_mid_flush),
            (
                "recoveries that replayed records",
                self.recoveries_with_records,
            ),
            ("excused losses", self.excused),
            ("lost fsyncs", self.lost_fsyncs),
            ("bit rot", self.bit_rot),
            ("torn writes", self.torn_writes),
            ("tables written", self.tables_written),
            ("log segments deleted behind a flush", self.segments_deleted),
            (
                "orphans removed after a crash mid-flush",
                self.orphans_removed,
            ),
            (
                "tables dropped for a fault the trace explains",
                self.tables_dropped,
            ),
            ("manifest fallbacks", self.manifest_fallbacks),
            ("missing log heads, discarded", self.head_gaps),
            ("batches", u32::try_from(self.batches).unwrap_or(u32::MAX)),
            (
                "writes without a sync",
                u32::try_from(self.unsynced_writes).unwrap_or(u32::MAX),
            ),
            (
                "checkpoints opened fresh after a crash",
                u32::try_from(self.checkpoints_verified).unwrap_or(u32::MAX),
            ),
            ("compactions", self.compactions),
            ("compactions below level 0", self.compactions_below_level_0),
            ("input tables deleted", self.tables_deleted),
            (
                "writes dropped by compaction",
                u32::try_from(self.versions_dropped).unwrap_or(u32::MAX),
            ),
            (
                "tombstones dropped by compaction",
                u32::try_from(self.tombstones_dropped).unwrap_or(u32::MAX),
            ),
            // PROPOSED(D-055): the sweep runs all four primitives.
            ("installs", u32::try_from(self.installs).unwrap_or(u32::MAX)),
            (
                "range deletes",
                u32::try_from(self.range_deletes).unwrap_or(u32::MAX),
            ),
            (
                "span checkpoints",
                u32::try_from(self.span_checkpoints).unwrap_or(u32::MAX),
            ),
            ("seeks", u32::try_from(self.seeks).unwrap_or(u32::MAX)),
            (
                "seeks walking a recovered engine",
                u32::try_from(self.recovery_seeks).unwrap_or(u32::MAX),
            ),
        ] {
            assert!(seen > 0, "the sweep never saw {what}: {self:?}");
        }
        // A crash inside a compaction needs one to land in the few operations between
        // an output's write and the manifest's: about one seed in six. Twenty seeds
        // cannot promise one; a hundred can.
        if self.seeds >= 100 {
            assert!(
                self.crashes_mid_compaction > 0,
                "the sweep never saw a crash inside a compaction: {self:?}"
            );
            assert!(
                self.refusals > 0,
                "the sweep never saw a store refused for a fault: {self:?}"
            );
        }
        // The simulator raises no I/O error of its own, so a flusher that stopped hit
        // one the engine made (a stale segment it tried to delete twice, once).
        assert_eq!(
            self.flusher_failures, 0,
            "the flusher stopped on an error: {self:?}"
        );
        assert!(
            self.ops as u64 > 100 * self.seeds,
            "too few ops to mean much: {self:?}"
        );
    }
}
