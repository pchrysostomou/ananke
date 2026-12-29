//! The Phase 2 sweep (SPEC.md §3): the correct server holds every invariant of
//! RAFT.md §2 on every seed under the full network fault model, partitions, one-way
//! blocks and crashes with the disk model, and each known-buggy variant this stage
//! ships (RAFT.md §5) is caught on some seed. The catch rate of each is printed, so a
//! hundred-seed run reports it.

use std::collections::BTreeSet;
use std::sync::Mutex;
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{ClientOp, DropReason, Instant, TraceEvent};
use ananke_raft::core::{Variant, Variants};
use ananke_raft::invariants::{self, Checker, IncomingJudged};
use ananke_raft::message::Message;
use ananke_raft::store::{LOST_STATE, STORE_MARKER};
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_shard::variant::NodeVariants;
use ananke_sim::raft::DRIFT_BOUND_PPM;
use ananke_sim::raft::slow_clock::{GoesOnFor, few_went_on};
use ananke_sim::raft::{self, Fault, Moved, RecordTime, TimerResets};
use ananke_sim::{
    VariantOutcome, assert_decided, before_due_ticks, lease, released_seeds, seeds, sweep, tally,
    traced, variant_violation, verdict, violations, write_trace,
};
use moirae_trace::trace_hash;

/// Two runs with the same seed produce byte-identical traces.
#[test]
fn same_seed_gives_byte_identical_trace() {
    let first = raft::run(42, Variant::Correct);
    let second = raft::run(42, Variant::Correct);
    assert_eq!(first.jsonl().as_bytes(), second.jsonl().as_bytes());
}

/// The pinned hash of the seed-42 trace (`out/raft-42.jsonl`) of the correct server on
/// one group, under the pin rule `sim/tests/echo.rs` states: FNV-1a 64
/// (`moirae_trace::trace_hash`) over the **body**, every line after the header, whose
/// crate version must not move the pin. When D-097 and D-098 recorded the trace by hand,
/// while nothing asserted it (issue #97), the whole file was 13 241 905 bytes and hashed to
/// SHA-256 `c5b8d814dc0956af28bef72f8f9e0bbc959053a2173d7d1d96e3423a6c6540e8`. The value
/// moves only in a commit that moves the one-group schedule or its trace, which updates it
/// and says why (CONTRIBUTING.md).
///
/// It was `63099038ab531265` until the batch of D-209 to D-220. The first record that differs
/// is at 2.869 s: server 1, a leader that had just stepped down, campaigned at its next tick,
/// and waits for an election timeout now (D-219). D-212 and D-215 move the run further.
/// It was `27d69a7de32d2221` until D-226: the chunks of a snapshot's stream and the answers
/// to them name their take, and the studio's decoding shows it. No record moved.
/// It was `2498307871ef924b` until D-231. The first record that differs is at 266.402 ms: server
/// 3 leads, a follower's rejection has just confirmed a read of `k0`, and the leader serves it
/// there, where it let it wait for the next success before.
/// It was `782138d592518d9b` until D-249. The first record that differs is at 1.544068 s: a client
/// was refused by a server that does not lead, and waits out its pause, where it sent the same
/// command to another server at once.
/// It was `047ca638828d0717` until D-279. The first record that differs is at 266.402 ms: server 3
/// leads and has confirmed a read of `k0`, and an append to server 1 goes out before the read is
/// served. The rule for the answers that wait first counts at 7.880 s: server 1 stays in office
/// there, where it gave its office up.
// D-279: the value once a tick that is due goes before the next read.
// D-249: the value once the client waits after a refusal.
// D-231: the value once a rejection serves the reads that it confirms.
// D-226: the value with the take in the decoding.
// D-221: the value after D-212, D-215 and D-219.
// D-105: seed 42's one-group trace asserted, not only written (#97).
const SEED_42_BODY_HASH: &str = "f0c1ee13959af4f4";

/// The seed-42 trace is written for the studio, and its body hashes to the pinned
/// value. The run is the studio's example and not a seed a sweep found, so what is
/// pinned is the trace itself rather than a mechanism. It is written first, so a
/// mismatch leaves the new bytes on disk to diff.
// D-105: seed 42's one-group trace asserted, not only written (#97).
#[test]
fn the_seed_42_trace_is_written_for_the_studio() {
    let report = raft::run(42, Variant::Correct);
    let jsonl = report.jsonl();
    write_trace("raft-42", &jsonl);
    report.check().unwrap();
    let body = jsonl.split_once('\n').map_or("", |(_, rest)| rest);
    assert_eq!(
        trace_hash(body),
        SEED_42_BODY_HASH,
        "seed 42's one-group trace moved: the commit that moves it updates the pin and says why"
    );
}

/// The run of `seed` as it was before D-249 and D-250: the client takes any refusal for an answer
/// and carries no record of what it sent, and a leader takes a snapshot while it streams one and
/// takes writes while it hands over. Any file begins a snapshot's stream at its receiver as well,
/// and a row of reads goes before the ticks that are due, for D-254 and D-279 came later still. The
/// store is that of before D-282 ([`the_store_before`]). It is for the pins that were settled on
/// those runs, after the other decisions of [`raft::run_as_found`], which takes those out as well.
// D-249, D-250, D-254, D-279, D-282
fn run_before_d_249(seed: u64, variants: impl Into<Variants>) -> raft::Report {
    run_scheduled_before_d_249(seed, raft::Schedule::draw(seed), variants)
}

/// [`run_before_d_249`] under `schedule`.
// D-249, D-250
fn run_scheduled_before_d_249(
    seed: u64,
    schedule: raft::Schedule,
    variants: impl Into<Variants>,
) -> raft::Report {
    raft::run_on(
        raft::Cluster::OneGroup,
        seed,
        schedule,
        variants
            .into()
            .with(Variant::TakesWhileItStreams)
            .with(Variant::WritesDuringAHandOver)
            .with(Variant::StreamBeginsAnywhere)
            .with(Variant::ReadsBeforeADueTick)
            .with(Variant::WaitingAnswersDoNotCount),
        NodeVariants::correct(),
        the_store_before()
            .with(RangeVariant::ClientTakesAnyRefusal)
            .with(RangeVariant::SpanBeforeRecord),
    )
}

/// The run of `seed` as it was before D-254: any file begins a snapshot's stream at its receiver,
/// a row of reads goes before the ticks that are due, for D-279 came later still, the store is that
/// of before D-282, and nothing else is changed. It is for the pins that were settled on the runs
/// that D-249 and D-250 left: D-254 moves about half of the sweep's runs, and each of these pins
/// holds the run it was settled on and asserts there what it asserted before.
// D-254, D-279, D-282
fn run_before_d_254(seed: u64, variants: impl Into<Variants>) -> raft::Report {
    let before = variants.into().with(Variant::StreamBeginsAnywhere);
    let before = before.with(Variant::ReadsBeforeADueTick);
    run_on_the_store_before(seed, before.with(Variant::WaitingAnswersDoNotCount))
}

/// The run of `seed` as it was before D-279: a row of reads goes before the ticks that are due, and
/// the answers that wait do not count before an office ends. The store is that of before D-282, and
/// nothing else is changed. It is for the pins that D-279 moved. Each runs as it was found and asserts
/// there what it asserted before.
// D-279, D-282
fn run_before_d_279(seed: u64, variants: impl Into<Variants>) -> raft::Report {
    run_on_the_store_before(seed, before_due_ticks(variants))
}

/// The range set that gives a server of one group the store of before D-282
/// ([`ananke_sim::store_of`]): its walks enter every table, and no install asks for a round of merges.
// D-282
fn the_store_before() -> RangeVariants {
    RangeVariants::of(&[RangeVariant::MetaReadAtEachApply])
}

/// The run of `seed` as it was before D-282: on the store of that time, and nothing else is changed.
/// It is for the pins that D-282 moved.
// D-282
fn run_on_the_store_before(seed: u64, variants: impl Into<Variants>) -> raft::Report {
    raft::run_on(
        raft::Cluster::OneGroup,
        seed,
        raft::Schedule::draw(seed),
        variants.into(),
        NodeVariants::correct(),
        the_store_before(),
    )
}

/// The cores' set of a run with rule 1 of D-231 off as well: the leader lets a read that a
/// rejection has confirmed wait for the next success. It goes with [`run_before_d_249`], for the
/// decisions came in that order.
// D-231, D-249
fn before_d_231(variants: impl Into<Variants>) -> Variants {
    variants.into().with(Variant::ConfirmedReadWaitsForSuccess)
}

/// Seed 164, found by a local ten-thousand-seed run on 1373601: the first
/// correct-server failure a ten-thousand-seed run produced, and a gap in the timer
/// check rather than in the server. Server 2 was about sixty-eight entries behind
/// when server 3, leading term 12 with its log through index 276 and its snapshot
/// at 210, began feeding it `InstallSnapshot` chunks at 11.854 s: it had appended
/// through 208. At 13.340 s the check flagged it for 399.26 ms without an
/// AppendEntries or a granted vote, against its 399.19 ms bound. Nobody led in
/// that stretch: server 3 had lost its quorum at 12.936 s and was pre-voting, and
/// the 21 chunks server 2 received in it were that deposed leader's leftover
/// stream. The check read only AppendEntries as contact; it now counts an
/// InstallSnapshot of the receiver's term or later as a reset too, by its term
/// and not by who sent it (D-030's stanza, f54b468). The same stretch also holds
/// an install's restatement, at 13.143 s, so D-039's later arm alone
/// would have silenced it as well: no predicate on this seed isolates the
/// InstallSnapshot arm.
///
/// Today the seed does not reach that situation, and the test asserts so. Re-audited on
/// the tree with the key layout and the store's format record (D-059, D-060), which
/// moved every raft schedule again after D-056's send queue had: every start now reads
/// a record before the engine opens and every Raft key carries eight more bytes, so the
/// simulated disk's latency, torn-write and bit-rot draws move from the first start on,
/// and the run after it is another run. On it the timer replay that reads AppendEntries
/// alone as a leader's contact finds no gap at all: no follower goes past its bound, fed
/// by snapshot chunks or not, over four refusals — server 2's for lost state at
/// 6.405597155 s (tables 1 and 3 dropped) and server 3's three, from 8.66689086 s, for a
/// manifest its `CURRENT` names and that cannot be read and then twice on the store's
/// durable lost mark. The day [`raft::Report::snapshot_fed_timer_gaps`] is not empty,
/// the seed reaches the situation again and the pin should assert it: those gaps
/// present, and the check green.
///
/// With D-056's queue alone the replay also found no gap, over three refusals of server
/// 3. On the tree before the queue the fault list was the same through the 9.691 s
/// partition, but the run elected a different leader after it: server 2 finished its
/// install before the 12.541 s partition, and the longest AppendEntries-less stretch
/// that held an InstallSnapshot was 161.6 ms, server 3's from 11.822 s, against its
/// 394 ms bound.
///
/// D-047 does not bear on this seed: its failure was a gap in the timer
/// check's rules — no reset for an InstallSnapshot — which neither of a record's two
/// times supplies. The replay now reads records by decision time, which moves only
/// the resets a server makes at a step — a campaign, a granted vote, a step-down —
/// earlier, by the persist each waited on. The numbers above are the same under it.
/// On the trace the seed failed with, which carries no decision times, the
/// predicate still finds its one gap, and the reset that ended it, a granted vote,
/// was traced 30.4 ms after the gap was flagged: no persist could have put its
/// decision before the flag, a vote's lag being at most 6.89 ms over the correct
/// server's first 3 000 seeds on this tree.
#[test]
fn seed_164_which_a_local_ten_thousand_seed_run_found_stays_green() {
    let report = raft::run(164, Variant::Correct);
    report.check().unwrap();
    let gaps = report.snapshot_fed_timer_gaps();
    assert!(
        gaps.is_empty(),
        "seed 164 reaches a snapshot-fed timer gap again — a follower past its bound on \
         AppendEntries alone while InstallSnapshot chunks of its term arrive: {gaps:?}; \
         pin the mechanism: those gaps present and the check green"
    );
}

/// Seed 385, found by a local ten-thousand-seed run on f54b468: server 1, cut off
/// alone by the partition at 14.035 s while it finished installing snapshot 329 —
/// its last chunk arrived at 14.020 s and the leader's last AppendEntries at
/// 14.031 s — completed the install locally, and the install's restatement at
/// 14.260 s rebuilt its core with a fresh election timer, so it campaigned at
/// 14.358 s: 98 ms after the restatement, 327 ms after the leader's last contact
/// and 25 ms past its 302 ms bound. The check did not know that the restatement
/// resets the timer; it now counts one on a server that never went down as the
/// leader's contact (D-039).
///
/// Today the seed does not reach that situation, and the test asserts so. Re-audited
/// on the tree with the key layout and the store's format record (D-059, D-060), which
/// moved every raft schedule again (see seed 164's pin): the timer replay without
/// D-039's arm finds no gap anywhere on the run, so there is no stretch for a
/// restatement to rescue, and the run holds no refusal at all — no store on it is
/// damaged past its own recovery, over seven crashes and six isolations.
/// With the check green, [`raft::Report::timer_gaps_rescued_by_restatement`] is every
/// gap of that replay; the day it is not empty the seed reaches the situation again,
/// and the pin should assert it: those gaps present, and the check green.
///
/// With D-056's queue alone the replay also found no gap, over five refusals. On the
/// tree before the queue the partition isolated server 1 alone as the failing
/// run's did, but leader 3 had compacted only through 324, so server 1 was kept
/// current by AppendEntries and had no install in flight; it pre-voted 131.6 ms after
/// the leader's last AppendEntries, 43.5 % of its bound, with no restatement between.
///
/// D-047 does not bear on this seed: its failure was the timer check not
/// knowing that an install's switch starts a fresh timer — a missing rule — which
/// neither of a record's two times supplies. The restatement that rule reads is
/// traced as the new incarnation starts and has one time. The replay now reads
/// records by decision time; the numbers above are the same under it. On the trace
/// the seed failed with, which carries no decision times, the predicate still finds
/// its one gap, and the reset that ended it, the pre-candidate campaign, was traced
/// 22.9 ms after the gap was flagged; a pre-vote campaign persists nothing and is
/// traced as its step is taken.
#[test]
fn seed_385_which_a_local_ten_thousand_seed_run_found_stays_green() {
    let report = raft::run(385, Variant::Correct);
    report.check().unwrap();
    let gaps = report.timer_gaps_rescued_by_restatement();
    assert!(
        gaps.is_empty(),
        "seed 385 reaches an install's restatement inside a follower's timer window again, \
         with the campaign after the bound: {gaps:?}; pin the mechanism: those gaps present \
         and the check green"
    );
}

/// Seed 2605, the ten-thousand-seed nightly's (GitHub run 35111624618,
/// `phase-3-stage-a` at 1a1cad2, PR #60): the window in which a server adopts a
/// completed install, which it spends with no core and no election timer, and
/// which the check was charging to the leader's last contact before it.
///
/// Server 3 heard the leader's last AppendEntries at 19.679704065 s. Its install of
/// snapshot 374 completed 24.655 ms later — decided at 19.704359292 s, durable at
/// 19.763649610 s — and that completion retired its incarnation (D-030: "the
/// completed install retires the incarnation and the next open adopts the staged
/// store"). The adoption that followed took 297.707 ms: `RaftAdopted` at
/// 19.880743071 s, the store's format record, the engine, the WAL. Only the
/// restatement at 20.002065925 s armed the next core's first tick. The check had
/// the server running throughout, so at 19.994418991 s — the first record past the
/// bound, 8.4 ms before the restatement — it flagged 314.715 ms against server 3's
/// 313.983572 ms bound and the nightly panicked. The fix is PROPOSED D-063, in the
/// check alone: a completed install takes the server out of the replay's running set
/// until its restatement puts it back, the same treatment a crash gets.
///
/// Re-audited under D-069, which moved every raft schedule that serves a read (the read
/// is served at one engine version now, an extra engine read on the path). **The seed no
/// longer reaches the window, and no seed of the first thousand does**, so there is
/// nowhere to move the pin and the test asserts the absence with its reason, as
/// D-056's re-audit did for the pair on seed 132. The search SHARD.md §12 asks for at
/// such a move was run over seeds 0..1000 in release: the replay without D-063's arm —
/// the check as it stood on 1a1cad2 — finds a gap holding a completed install on 0 of
/// them. On this seed it finds no gap at all, although the run holds 14 adoption
/// windows, so it is not that the seed stopped adopting: it is that no adoption's
/// window now overlaps a stretch the timer replay flags. The test asserts both, the
/// windows being there and the replay being empty, so neither half can go vacuous.
///
/// Re-audited again under D-078, which moves every schedule once more: a follower now
/// writes a snapshot record and deletes log keys where it wrote and deleted nothing, so
/// every simulated disk draw from the first compaction on is another draw and the run
/// after it is another run. The correct half is where it was — the run holds **20**
/// adoption windows now, the replay without D-063's arm still finds no gap at all, and
/// no adoption window overlaps a flagged stretch — so this pin keeps asserting that
/// absence with its reason, and both halves are still asserted so neither goes vacuous.
///
/// **The pair has come back.** `ResetTimerOnAnyRpc`, the variant the timer rule is
/// written for (RAFT.md §5, moirae rule 5), *is* caught here again: the run's majority
/// is up at its end now, so RAFT.md §2's carve-out (D-035) no longer withholds the
/// bound, and the replay's five gaps — none of them holding a completed install, so
/// D-063's arm exempts none — make the first of them the run's violation. The pin
/// asserts the catch, in the words the check reports it in, as CONTRIBUTING.md asks of
/// a pin whose mechanism is reachable again: the absence it asserted before D-078 was
/// the weaker statement and is gone. The variant's catch is asserted at every tier by
/// its own sweep, `a_server_that_resets_its_timer_on_any_message_is_caught`.
///
/// Re-audited under D-231, which moves every run that serves a read. The run has 19 adoption
/// windows and still no gap. **The window itself is back, on other seeds**: the first thousand
/// have none, and a search of seeds 0..17000 found two, 8261 and 16153, with a gap that holds a
/// completed install and that the replay flags without D-063's arm and the three later ones. The
/// correct server passes both. The test asserts the gap on seed 8261: server 1 last hears its
/// leader at 8.068 s, an install completes in the stretch, and that replay flags it at 8.365 s.
/// One of the later arms exempts the stretch as well, since the correct server passes the seed
/// with D-063's arm alone off too. So the pin does not hold that arm by itself.
/// Seed 2605 under the variant is caught by the liveness check now, which is asked before the
/// timer check: no client write completes after the last heal. The cause is the variant's bug.
/// Server 1 last hears a leader at 43.476 s and does not campaign again. Server 2 sends it
/// pre-votes to the end of the run. Server 1 refuses each of them, and each resets its timer.
/// Server 3 has no store that counts, so nobody can win. That stretch is the last of the nine
/// that the timer replay finds on the run, and the test asserts all of it beside the verdict.
///
/// D-249 and D-250 moved both seeds. Seed 8261 still adopts installs, and no stretch of its run
/// is flagged any more. None of seeds 0..1000 has such a stretch, as before. So the gap is
/// asserted on the run before the two, and its absence on the run as it stands. Seed 2605 under
/// the variant is caught by the timer check itself again, over the first of three gaps. Its
/// catch by the liveness check is asserted on the run before the two.
///
/// **D-279 moved seed 2605 under the variant.** The timer replay finds two gaps on it as things stand, but
/// the run ends without a majority up, so the check asks for none (D-035). The catch stands on the run
/// before that rule.
// D-231: the window on seed 8261, and the variant's catch as it is now.
// D-249, D-250: the window on seed 8261 as it was, and the timer check's own catch of the
// variant.
// D-279: that catch on the run before it.
#[test]
// PROPOSED(D-063): a server adopting a completed install has no election timer.
fn seed_2605_which_the_nightly_found_is_an_adoption_window_and_still_catches_the_variant() {
    let report = raft::run(2605, Variant::Correct);
    report.check().unwrap();
    assert!(
        !report.adoption_windows().is_empty(),
        "seed 2605 adopts no install at all, so the absence below says nothing: re-audit the pin"
    );
    let gaps = report.timer_gaps_rescued_by_adoption();
    assert!(
        gaps.is_empty(),
        "seed 2605 reaches an adoption window inside a timer gap again: {gaps:?}; pin the \
         mechanism — that gap present, holding one completed install, and the check green"
    );
    assert_eq!(
        report.timer_gaps(TimerResets::WITHOUT_ADOPTION),
        Vec::new(),
        "the check as it stood on 1a1cad2 flags a stretch on seed 2605 again, which D-063's \
         arm may or may not exempt: re-audit the pin"
    );

    // D-231: the window, on a seed that reaches it.
    // D-249, D-250: on the run before them. As things stand no stretch of the seed holds an install.
    let now = raft::run(8261, Variant::Correct);
    now.check().unwrap();
    assert!(
        !now.adoption_windows().is_empty(),
        "seed 8261 adopts no install at all, so the absence below says nothing: re-audit the pin"
    );
    let gaps = now.timer_gaps_rescued_by_adoption();
    assert!(
        gaps.is_empty(),
        "seed 8261 reaches an adoption window inside a timer gap again: {gaps:?}; pin the gap on \
         the server as it stands"
    );
    let reached = run_before_d_249(8261, Variant::Correct);
    reached.check().unwrap();
    let gaps = reached.timer_gaps_rescued_by_adoption();
    let [gap] = gaps.as_slice() else {
        panic!(
            "seed 8261 no longer has exactly one timer gap that holds a completed install: \
             {gaps:?}; pin another seed that has one"
        );
    };
    assert_eq!(
        (gap.server, gap.adoptions, gap.since, gap.at),
        (
            1,
            1,
            Instant::from_nanos(8_068_384_106),
            Instant::from_nanos(8_365_046_486)
        ),
        "seed 8261's gap has moved: {gap:?}"
    );

    // The pair, a catch again since D-078: the majority is up at the run's end, so the
    // timer bound is asked of it. The liveness check is asked first (D-231).
    // PROPOSED(D-078): a follower compacts its log to its own applied index.
    // D-249, D-250: as things stand the timer check itself catches the variant here.
    // D-279: that is the run before it. As things stand the replay finds two gaps, and the run ends
    // without a majority, so the bound is not asked of it (D-035).
    let now = raft::run(2605, Variant::ResetTimerOnAnyRpc);
    let found = now.timer_gaps(TimerResets::ALL).len();
    assert_eq!(
        (now.check(), now.majority_up(), found),
        (Ok(()), false, 2),
        "seed 2605 under ResetTimerOnAnyRpc: where it is caught as things stand, run the pin there"
    );
    let buggy = run_before_d_279(2605, Variant::ResetTimerOnAnyRpc);
    let gaps = buggy.timer_gaps(TimerResets::ALL);
    let first = "timers: server 3's replica of range 2 heard from no leader of its term and granted \
                 no vote since Instant(6.9076554s) and had not campaigned by Instant(7.223671595s)";
    assert_eq!(
        (
            buggy.check(),
            gaps.len(),
            gaps.first().map(|gap| gap.violation())
        ),
        (
            Err(format!("seed 2605: {first}")),
            3,
            Some(first.to_owned())
        ),
        "seed 2605's catch of ResetTimerOnAnyRpc by the timer check has moved: {gaps:?}"
    );
    assert!(
        buggy.majority_up() && gaps.iter().all(|gap| gap.adoptions == 0),
        "seed 2605 under ResetTimerOnAnyRpc ends without a majority (D-035), or a gap of it rests \
         on a completed install, which D-063 exempts: {gaps:?}"
    );
    assert_eq!(
        buggy.timer_gaps(TimerResets::WITHOUT_ADOPTION),
        gaps,
        "D-063's arm moved what the timer check finds under ResetTimerOnAnyRpc on seed 2605"
    );
    // And the run before them, where the liveness check catches it.
    let buggy = run_before_d_249(2605, Variant::ResetTimerOnAnyRpc);
    assert_eq!(
        buggy.check(),
        Err(
            "seed 2605: liveness: no client write completed after the last heal at \
             Instant(46.044s)"
                .to_owned()
        ),
        "seed 2605's catch of ResetTimerOnAnyRpc has moved: re-audit the pin"
    );
    assert!(
        buggy.majority_up(),
        "seed 2605 under ResetTimerOnAnyRpc no longer ends with its majority up, so the timer \
         bound is withheld from the run (D-035) and the catch above cannot be the reason: \
         re-audit the pin"
    );
    let gaps = buggy.timer_gaps(TimerResets::ALL);
    assert_eq!(
        (gaps.len(), gaps.first().map(|gap| gap.violation())),
        (
            9,
            Some(
                "timers: server 1's replica of range 2 heard from no leader of its term and \
                 granted no vote since Instant(6.250177793s) and had not campaigned by \
                 Instant(7.817764515s)"
                    .to_owned()
            )
        ),
        "seed 2605's replay no longer finds the variant out nine times over: {gaps:?}; \
         re-audit the pin"
    );
    // D-231: the last of them lasts to the end of the run, which is why no write completes.
    let last = gaps.last().expect("nine gaps");
    assert_eq!(
        (last.server, last.since),
        (1, Instant::from_nanos(43_476_094_037)),
        "seed 2605's last gap has moved: {last:?}; re-audit the pin"
    );
    assert!(
        !buggy
            .records
            .iter()
            .any(|r| r.at > last.at && matches!(r.event, TraceEvent::RaftTerm { server: 1, .. })),
        "server 1 of seed 2605 campaigns, or takes a term, after its last gap at {:?}, so the \
         liveness verdict may have another cause: re-audit the pin",
        last.at
    );
    assert!(
        buggy.records.iter().any(|r| r.at > buggy.last_heal
            && matches!(
                r.event,
                TraceEvent::RaftVote {
                    server: 1,
                    candidate: 2,
                    granted: false,
                    pre: true,
                    ..
                }
            )),
        "server 1 of seed 2605 hears no pre-vote of server 2 after the last heal, which is what \
         keeps it from campaigning under the variant: re-audit the pin"
    );
    assert_eq!(
        buggy.impaired_voters().get(&2),
        Some(&BTreeSet::from([3])),
        "seed 2605 under ResetTimerOnAnyRpc no longer ends with server 3 alone impaired: re-audit \
         the pin"
    );
    assert!(
        gaps.iter().all(|gap| gap.adoptions == 0),
        "a gap of ResetTimerOnAnyRpc on seed 2605 now rests on a stretch holding a completed \
         install, which D-063 exempts: {gaps:?}"
    );
    assert_eq!(
        buggy.timer_gaps(TimerResets::WITHOUT_ADOPTION),
        gaps,
        "D-063's arm moved what the timer check finds under ResetTimerOnAnyRpc on seed 2605"
    );
}

/// The ten-thousand-seed nightly's seed 7381, on ea6fe7d: server 2 held snapshots
/// through index 128 when it was crashed at 6.304 s, leading term 7, by a Figure 8
/// driver. Its restart was refused at 6.641 s, `MANIFEST-000005` unreadable, and
/// the leader re-seeded it from snapshot 58, the newest that leader had and below
/// the floor the lost store had reached. It appended past 58 and applied through
/// 64, was crashed again at 8.068 s, and on restart its restatement recovered an
/// applied index of 65. The checker's snapshot floor only ever rose, so it still
/// stood at the lost store's 128 and read index 65 as covered by it rather than
/// held by the log, and state machine safety reported that the log did not hold
/// it. An installed snapshot now sets the floor exactly (D-030, cb15eb1).
///
/// Today the seed does not reach that situation, and the test asserts so: no
/// restatement replays an index between the exact floor and the risen one, and no
/// install lowers a floor at all, which is the only way the two rules ever
/// disagree. Re-audited on the tree with the key layout and the store's format record
/// (D-059, D-060), which moved every raft schedule again (see seed 164's pin): the
/// run's only refusal is server 1's at 6.396598792 s, for lost state (table 1
/// dropped), and every install on the run lands at or above the floor its receiver had
/// reached, which [`raft::Report::floor_lowering_installs`] says directly by being
/// empty. So the two floor rules agree at every event, the seed would pass the old
/// checker too, and this pin holds the seed green without exercising the fix. (With
/// D-056's queue alone the one refusal was server 2's at 12.575 s, floor 295, re-seeded
/// from 334; before the queue it was server 2's at 12.585 s for a missing log head,
/// floor 251, re-seeded from 312.) The day
/// [`raft::Report::floor_lowering_installs`] is not empty, the seed is near the
/// situation again and the pin should be re-audited; the day
/// [`raft::Report::recoveries_under_a_lost_floor`] is not empty, it should assert
/// the mechanism: that replay present, and the check green.
///
/// D-047 does not bear on this seed: its failure was the checker's floor
/// never coming back down on a re-seed, a gap in a fold that reads records in
/// order and no time at all, so neither of a record's two times could have
/// prevented it; both predicates are the same fold and unchanged.
#[test]
fn seed_7381_which_the_first_nightly_found_stays_green() {
    let report = raft::run(7381, Variant::Correct);
    report.check().unwrap();
    let replays = report.recoveries_under_a_lost_floor();
    assert!(
        replays.is_empty(),
        "seed 7381 replays a recovered applied index under a lost floor again: {replays:?}; \
         pin the mechanism: that replay present and the check green"
    );
    let lowered = report.floor_lowering_installs();
    assert!(
        lowered.is_empty(),
        "seed 7381 installs a snapshot below a floor its server had reached, where the old \
         floor rule and the exact one part: {lowered:?}; re-audit the pin"
    );
}

/// The ten-thousand-seed nightly's seed 6325 (run 34496762339): server 1 finished
/// installing a snapshot at index 129 and the schedule crashed it forty-one
/// milliseconds later, inside the adoption's copy. The adoption as built had
/// removed the old store's `CURRENT` and files before the copies' directory
/// entries were synced, so the crash lost the copied tables; its bit rot landed
/// on the staging directory's `CURRENT`, which the next start swept as debris —
/// the only copy left; and the engine, finding nothing on disk, opened a fresh
/// store. A voter holding term 5 and a hundred and nineteen committed entries
/// restated term 0, applied 0, and committed-entries-stay reported the
/// truncation from index 1. The adoption now copies and syncs first and switches
/// `CURRENT` last, a damaged staging `CURRENT` is refused rather than swept, and
/// a directory carrying the store marker never opens fresh (D-041).
///
/// Today the seed does not reach that situation, under the correct server or the
/// adoption as built, and the test asserts both. The crash that hit the nightly's
/// adoption was no aimed fault but the schedule's first, `Crash { server: 1 }` for
/// 312 ms, half a second after the second lease trial heals, and it still fires;
/// the seed draws neither the adoption crash storm nor the crash aimed at an
/// install. What moved is the install it hit. Re-audited on the tree with the key
/// layout and the store's format record (D-059, D-060), which moved every raft schedule
/// again (see seed 164's pin): that crash lands at 5.812 s under both servers now, and
/// under each it comes *before* server 1's next adoption rather than after one — 691 ms
/// before the window that opens at 6.503404315 s under the correct server, and 712 ms
/// before the one at 6.523678468 s as built. No crash lands inside any of the correct
/// run's 6 adoption windows or the variant's 6: the nearest a crash comes to a window of
/// its own server is those 691 ms under the correct server and 686 ms as built (server
/// 2, crashed at 12.033 s, installing at 12.718711936 s), and the variant passes the
/// seed. (With D-056's queue alone the crash landed 247 ms and 126 ms after an adoption
/// closed, over 8 and 9 windows; before the queue, 262 ms and 230 ms after, over 12 and
/// 9.) The day
/// [`raft::Report::adoption_windows`] shows a crash inside one, the pin should
/// assert the mechanism: under `AdoptionAsBuilt` the truncation from index 1
/// reported, and under the correct server the adoption re-run or the staging
/// store refused, and the check green.
///
/// That day came with D-231, for half of it. Under the adoption as built the schedule's crash at
/// 18.491 s falls into server 1's adoption, 1.3 ms after the install was complete. But it leaves
/// no empty directory: the next open finds table 24 damaged and refuses the store for lost state,
/// so nothing is truncated and the run passes. No crash meets the correct server's 12 adoptions.
/// The test asserts both runs as they were before D-231, and as they are now.
///
/// The whole mechanism is pinned on seed 9, where a crash falls into an adoption of server 1 under
/// both servers. As built, server 1 truncates its log from index 1 below its commit index. The
/// correct server adopts again and passes. Over seeds 0..1000 the adoption as built is caught on
/// 63, as before D-231, and its sweep asserts the catch from a hundred seeds on.
///
/// D-249 and D-250 moved the seeds. Seed 6325 as built has no crash inside an adoption any
/// more, so that crash is asserted on the run before the two. The whole mechanism stood on seed
/// 6 until then, whose crash falls into an adoption of server 3 now, and as built it passes. Of
/// seeds 0..1000, 41 are caught as built and crash inside an adoption under both servers, where
/// it was 43. Seed 9 is one of the first, with server 1 in both runs.
///
/// **D-279 moved seed 9**, which passes as built as things stand and runs as it was before that rule. Seed
/// 11 stands beside it, with server 2: the lowest of 26 in the first thousand that are caught as built
/// and crash inside an adoption under both servers.
// D-231: the crash inside the adoption, on seed 6325 as built and on another seed under both servers.
// D-249, D-250: the whole mechanism on seed 9.
// D-279: seed 9 as it was, and seed 11.
#[test]
fn seed_6325_which_the_nightly_found_stays_green() {
    let crashed = |report: &raft::Report| -> Vec<(u64, Instant)> {
        let windows = report.adoption_windows();
        assert!(
            !windows.is_empty(),
            "seed {} under {:?} adopts no install at all: what is said of its adoptions means \
             nothing",
            report.seed,
            report.variants
        );
        windows
            .iter()
            .filter_map(|w| w.crashed.map(|at| (w.server, at)))
            .collect()
    };

    // D-231: as the server stands.
    let correct = raft::run(6325, Variant::Correct);
    assert_eq!(
        (crashed(&correct), correct.check()),
        (Vec::new(), Ok(())),
        "seed 6325 crashes a correct server inside an adoption, or fails: re-audit the pin"
    );
    // D-249, D-250: as built the seed has no crash inside an adoption any more. It had one before.
    let built = raft::run(6325, Variant::AdoptionAsBuilt);
    assert_eq!(
        (crashed(&built), built.check()),
        (Vec::new(), Ok(())),
        "seed 6325 as built crashes a server inside an adoption again, or is caught: pin the crash \
         on the server as it stands"
    );
    let built = run_before_d_249(6325, Variant::AdoptionAsBuilt);
    let at = Instant::from_nanos(18_491_000_000);
    assert_eq!(
        (crashed(&built), built.check()),
        (vec![(1, at)], Ok(())),
        "seed 6325 as built no longer crashes server 1 alone inside an adoption, or is caught: \
         re-audit the pin"
    );
    assert!(
        built.records.iter().any(|r| r.at > at
            && matches!(&r.event, TraceEvent::RaftRefused { server: 1, reason } if reason.starts_with(LOST_STATE))),
        "seed 6325 as built no longer refuses server 1's store for lost state after the crash, \
         which is why the run passes: re-audit the pin"
    );

    // D-231: the whole mechanism, on a seed that reaches it under both servers.
    // D-279: seed 9 as found, and seed 11, the lowest of 26 in the first thousand as things stand.
    let runs: [(Run, u64, u64, u64); 2] = [(run_before_d_279, 9, 1, 258), (raft::run, 11, 2, 373)];
    for (run, seed, server, commit) in runs {
        let built = run(seed, Variant::AdoptionAsBuilt);
        let violation = built.check().expect_err("the seed as built is caught");
        assert!(
            violation.starts_with(&format!(
                "seed {seed}: committed entries stay: server {server} truncated group 2 from index \
                 1 with commit index {commit}"
            )),
            "seed {seed} as built is caught over something else: {violation}"
        );
        let correct = run(seed, Variant::Correct);
        correct.check().unwrap();
        for report in [&built, &correct] {
            assert!(
                crashed(report).iter().any(|&(of, _)| of == server),
                "seed {seed} under {:?} no longer crashes server {server} inside an adoption: pin \
                 another seed",
                report.variants
            );
        }
    }
    // D-279: as built seed 9 passes as things stand.
    raft::run(9, Variant::AdoptionAsBuilt).check().unwrap();

    // As the seed was before D-231.
    for variant in [Variant::Correct, Variant::AdoptionAsBuilt] {
        let report = run_before_d_249(6325, before_d_231(variant));
        let windows = report.adoption_windows();
        assert!(
            !windows.is_empty(),
            "seed 6325 under {variant:?} adopts no install at all: the absence below means nothing"
        );
        let crashed: Vec<_> = windows.iter().filter(|w| w.crashed.is_some()).collect();
        assert!(
            crashed.is_empty(),
            "seed 6325 under {variant:?} crashes a server inside an adoption again: {crashed:?}; \
             pin the mechanism rather than the green"
        );
        assert_eq!(
            report.check().err(),
            None,
            "seed 6325 under {variant:?} no longer passes: re-audit the pin"
        );
    }
}

/// Seed 5909's wedge, the nightly's (run 34496762339, on ea6fe7d), and what the
/// correct server does with the seed today.
///
/// On the nightly's trace the leader's last commit was 329 at 13.43 s, and
/// nothing committed for the remaining 5.4 s of the run. Leader 1 had been
/// streaming snapshot 329 to server 2 since 13.872 s; between 15.261 s and
/// 15.370 s it re-took the same snapshot five times into `/raft/snap-329`, the
/// one directory that stream was reading, and the stream never completed — from
/// 15.361 s the leader sent `000010.sst` at offset 0 seven hundred times while
/// server 2 kept asking for `000005.sst` — so server 2 was never counted. Server
/// 3, refused and re-seeded, with a log ending at the 333 it had acknowledged, was
/// designated snapshot-fed and queued behind that never-completing stream: it
/// received no chunk, and every one of its 302 answers to the term-11 leader was
/// a rejection with hint 334. It was not a stale match index: that leader was
/// elected at 14.757 s, after server 3's last acknowledgement, and a new leader's
/// progress starts at `matched: 0`. So D-043's two bugs — the shared
/// directory scrambling the stream and one stream per leader queuing the other
/// follower behind it — explain the wedge on their own, and D-042's stale
/// `matched` did not occur in it. Takes are now versioned directories, a stream
/// pins the one it opened, and every designated follower is streamed to at once
/// (D-043). D-042 is a sound fix of its own, and today's correct run exercises it,
/// but it was not the fix for 5909.
///
/// Today's run does not replay the wedge. The correct server re-takes no index at
/// all here. What the test asserts is what the run does reach, and what it does
/// not. Re-audited on the tree with the key layout and the store's format record
/// (D-059, D-060), which moved every raft schedule again (see seed 164's pin): it
/// reaches D-042's reset on server 3, refused at 18.200834224 s on the marker its
/// lost-state refusal wrote, its progress reset by the leader at 18.206060773 s and
/// re-seeded at 18.492068093 s. (Before D-069's one-version read it was the same server
/// at 9.793751132 s; with D-056's queue alone it was server 1, refused at 7.025 s;
/// before the queue, server 3 at 18.696 s.) It does not
/// reach the wedge's shape: the run takes 29 snapshots and no two at one index, so no
/// re-take lands under a live stream to scramble it, and no follower goes uncounted
/// after the last heal.
///
/// D-231 moved the run off the refusal. No server refuses its store on it, so there is no
/// progress to reset. The path is asserted on the run as it was before, and its absence, for that
/// reason, on the server as it stands. There seed 680 has it, below, and the correct server takes
/// it on 810 of seeds 0..1000 (784 before D-231). D-249 moved the run again, and it refuses no store still.
///
/// **D-279 brought the refusal back.** As things stand server 3 refuses its store at 9.504 s, the leader
/// resets its progress at 9.511 s and it is re-seeded at 9.826 s. The run before that rule still refuses
/// no store.
// D-231: the path on the run as it was, and why the run does not take it now.
// D-279: the path as things stand, and its absence before.
#[test]
fn seed_5909_which_the_nightly_found_stays_green() {
    // D-279: the path is here again as things stand.
    let now = raft::run(5909, Variant::Correct);
    now.check().unwrap();
    assert!(
        now.refusal_reset_reseed(3).is_some(),
        "seed 5909 no longer refuses server 3, resets the leader's progress for it and re-seeds it \
         on the server as it stands: re-audit the pin"
    );
    assert_no_stream_wedge(&now);

    let before = run_before_d_279(5909, Variant::Correct);
    before.check().unwrap();
    assert!(
        refusals(&before).is_empty(),
        "seed 5909 refuses a store again before D-279: assert D-042's path there"
    );
    assert_no_stream_wedge(&before);

    let report = run_before_d_249(5909, before_d_231(Variant::Correct));
    report.check().unwrap();
    assert!(
        report.refusal_reset_reseed(3).is_some(),
        "seed 5909 no longer refuses server 3, resets the leader's progress for it and \
         re-seeds it: the D-042 path this pin asserts is gone; re-audit the pin"
    );
    assert_no_stream_wedge(&report);
}

/// Seed 5909 under each of the two variants D-045's Context names, and
/// under both of them at once, pinned to what it does on this tree, which is
/// pass, and to why.
///
/// The Context's premise was that the nightly's wedge needed both bugs, a stale
/// `matched` (D-042) beside a never-completing stream (D-043). Measured on the
/// nightly's trace it did not: the wedge was D-043's alone, as the test above
/// says. (The sentence here used to add "and seed 132 below agrees, where
/// `SharedSnapshotDir` alone fails exactly as the pair does". That was true of
/// the tree with D-056's send queue, where both were caught on seed 132; on this
/// tree neither is caught on it, which is what seed 132's own pin says, so the
/// clause is dropped rather than left contradicting the pin it cites.) The
/// variant set still makes the pair a run the sweep can ask about, and this seed
/// is asked.
///
/// No run of the seed has two uncounted followers. Re-audited under D-069, which moved
/// every raft schedule that serves a read (the read is served at one engine version now,
/// an extra engine read on the path), on top of the key layout and the store's format
/// record (D-059, D-060) before it (see seed 164's pin): D-042's half is reached under
/// `IgnoreIncarnation` alone and under the pair, on different servers, always
/// harmlessly, and the stream half is reached under neither. The test asserts each half
/// where it is reached and, with the reason, absent where not. No run of the seed takes
/// one index twice — the runs take 29, 29, 39 and 37 snapshots, each at a new index — so
/// no re-take can lie under a stream on any of them:
///
/// - under `IgnoreIncarnation` the leader's progress for server 3 goes stale — leader 2
///   of term 14 had 528 acknowledged, server 3 is refused at 18.193166069 s on the
///   marker its earlier lost-state refusal wrote, and of the leader's 373 probes after
///   that none goes below 528 while server 3 rejects 368 — and server 3 alone goes
///   uncounted after the last heal, which is one follower, not the wedge's two. (Before
///   D-069 the same half was reached on the same server and left nothing uncounted.)
/// - under `SharedSnapshotDir` nothing goes stale: its one refusal, of server 1 at
///   17.021205177 s, is reset by the leader and re-seeded at 17.490780068 s;
/// - under the pair the leader's progress for server 1 goes stale instead — leader 3 of
///   term 15 had 435 acknowledged and server 1 is refused at the same 17.021205177 s,
///   with 805 probes and 788 rejections after it — and server 1 alone goes uncounted
///   after the last heal.
///
/// (With D-056's queue alone only `IgnoreIncarnation` reached its half, on server 3 from
/// 9.503 s, and the pair reached neither. Before the queue each variant reached its own
/// half and the pair both, one after the other.)
///
/// Re-audited under D-078, which moves every schedule again — a follower writes a
/// snapshot record and deletes log keys where it wrote and deleted nothing, so every
/// disk draw from the first compaction on is another draw. The stream half is still out
/// of reach under every variant, and asserted so with its non-vacuity: 18 to 27 takes a
/// run, no index taken twice, nothing re-taken under a stream. D-042's half has moved
/// again: `IgnoreIncarnation` still leaves the leader's progress for server 3 stale, and
/// the pair now leaves nothing stale where it left server 1 stale before. **No variant
/// leaves anything uncounted after the last heal now** — the refusals land where the
/// leader's check-quorum window has already closed on them — so the uncounted set is
/// asserted empty everywhere, and the day one comes back the test says so and the pin
/// can be upgraded. The stale set is what still carries D-042's half here, and it is
/// asserted per variant, so a move either way is seen (CONTRIBUTING.md).
///
/// Re-audited under D-221: D-212 moved the run under `IgnoreIncarnation`, and D-219, D-212
/// and D-215 moved the other two. D-042's half is with the pair again and with nothing else:
/// the leader's progress for server 1 goes stale, and server 1 alone is uncounted after the
/// last heal, which is one follower and not the wedge's two. Under `IgnoreIncarnation` alone
/// servers 2 and 3 are refused and nothing goes stale. That is this seed's schedule and not
/// the variant: over seeds 0..1000 it leaves a stale progress on 409. Under
/// `SharedSnapshotDir` alone the refused servers, 1 and 3, are reset and re-seeded. The runs
/// take 22, 26 and 37 snapshots, and no index twice.
///
/// D-231 moved the three runs, and the seed says the same. D-042's half is under the pair and
/// under nothing else, on server 3 now: refused at 16.156 s for lost state, never counted again by
/// leader 2 of term 14, and the one follower uncounted after the last heal. `IgnoreIncarnation`
/// alone refuses no store. `SharedSnapshotDir` alone refuses server 3 at the same instant, resets
/// it and re-seeds it. The two runs that share one directory per index take an index twice again,
/// two takes of each run, and none of them under a live stream, so the stream half is still out
/// of reach. The runs take 33, 39 and 38 snapshots.
///
/// D-249 and D-250 moved the three runs, and D-042's half says the same at other instants: under
/// the pair server 3 is refused at 16.707 s, never counted again by leader 1 of term 14, and the one
/// follower uncounted after the last heal. `SharedSnapshotDir` alone refuses it at the same instant,
/// resets it and re-seeds it, and `IgnoreIncarnation` alone refuses no store. No run takes an index
/// twice now; seed 680 has that step, below. The runs take 33, 37 and 39 snapshots.
///
/// **D-279 moved the three runs**, which stand here before it and after it. As things stand D-042's half
/// is under `IgnoreIncarnation` alone as well as under the pair, on server 3 in both, and nothing goes
/// stale under `SharedSnapshotDir` alone. The two runs that share one directory per index take an index
/// twice again, none of them under a live stream. The runs take 33, 42 and 40 snapshots. Seed 0 has the
/// half under the pair and under nothing else there, on server 1: the lowest of 135 in the first
/// thousand.
// PROPOSED(D-078): a follower compacts its log to its own applied index.
// D-221: D-042's half under the pair, on server 1.
// D-231: the same half on server 3.
// D-249, D-250: no index taken twice.
// D-279: the seed before it and after it, and seed 0.
#[test]
fn seed_5909_passes_under_both_bugs_together_which_is_the_finding() {
    type RunOf = fn(u64, Variants) -> raft::Report;
    type Row = (&'static str, RunOf, u64, Variants, &'static [u64], bool);
    let ignored = Variants::from(Variant::IgnoreIncarnation);
    let shared = Variants::from(Variant::SharedSnapshotDir);
    let both = Variants::of(&[Variant::IgnoreIncarnation, Variant::SharedSnapshotDir]);
    // Of each run: the follower whose progress it leaves stale, which is the one uncounted after the
    // last heal, and whether it takes an index twice.
    // D-279: the seed before it and as things stand, and the lowest seed with D-042's half under the
    // pair alone as things stand.
    let (before, now): (RunOf, RunOf) = (run_before_d_279, raft::run);
    let runs: [Row; 9] = [
        ("before D-279", before, 5909, ignored, &[], false),
        ("before D-279", before, 5909, shared, &[], false),
        ("before D-279", before, 5909, both, &[3], false),
        ("as it stands", now, 5909, ignored, &[3], false),
        ("as it stands", now, 5909, shared, &[], true),
        ("as it stands", now, 5909, both, &[3], true),
        ("as it stands", now, 0, ignored, &[], false),
        ("as it stands", now, 0, shared, &[], false),
        ("as it stands", now, 0, both, &[1], false),
    ];
    for (how, run, seed, variants, left, twice) in runs {
        let report = run(seed, variants);
        assert_eq!(
            report.check().err(),
            None,
            "seed {seed} under {variants:?}, {how}, no longer passes: the pin's story is out of date"
        );
        assert_no_stream_wedge(&report);
        let takes = report.snapshot_takes();
        assert!(
            !takes.is_empty(),
            "seed {seed} under {variants:?}, {how}, takes no snapshot at all: the claim below is \
             vacuous, so re-audit the pin and `snapshot_takes`"
        );
        assert_eq!(
            took_an_index_twice(&takes),
            twice,
            "whether seed {seed} under {variants:?}, {how}, takes an index twice, which is the first \
             step of the wedge's stream half: re-audit the pin"
        );
        assert!(
            report.retakes_under_streams().is_empty(),
            "seed {seed} under {variants:?}, {how}, takes an index again under a live stream of it ({:?}): \
             re-audit the pin",
            report.retakes_under_streams()
        );
        let stale: Vec<u64> = (1..=raft::SERVERS)
            .filter(|&s| report.stale_progress(s).is_some())
            .collect();
        let uncounted = report.uncounted_after_heal();
        // D-042's half, where each run reaches it: one refused follower's progress
        // left stale, and that one follower alone uncounted after the last heal.
        assert_eq!(
            stale, left,
            "seed {seed} under {variants:?}, {how}, no longer leaves exactly {left:?} stale: \
             re-audit the pin"
        );
        assert_eq!(
            uncounted,
            left.iter().copied().collect::<BTreeSet<u64>>(),
            "seed {seed} under {variants:?}, {how}, no longer leaves exactly {left:?} uncounted after \
             the last heal: re-audit the pin"
        );
    }
}

/// The widest set of operation windows open at one instant, on the operations of
/// one key: how much concurrency the linearizability search must order there. A
/// pending operation is open to the end of the history.
// PROPOSED(D-080): the read-only candidates go first, together.
fn most_open_at_once(ops: &[&ananke_sim::lin::Op]) -> usize {
    let last = ops.iter().filter_map(|op| op.ret).max();
    let mut edges: Vec<(Instant, i64)> = Vec::new();
    for op in ops {
        edges.push((op.call, 1));
        edges.push((op.ret.or(last).unwrap_or(op.call), -1));
    }
    edges.sort();
    let (mut open, mut most) = (0i64, 0i64);
    for (_, step) in edges {
        open += step;
        most = most.max(open);
    }
    usize::try_from(most).expect("a count of operations")
}

/// The ten-thousand-seed nightly's seeds 3085 and 4065 (GitHub run 35705563274, on
/// 7127745): the first correct-server failures that were not violations at all. The
/// checker reported its own search budget — "332 of 397 operations placed before
/// the search budget ran out" on 3085's key `"k1"`, 376 of 438 on 4065's `"k0"` —
/// and both histories are in fact linearizable (issue #82).
///
/// The search branched over every candidate. A window of *w* concurrent reads of
/// one value is then 2^w different sets of linearized operations, all at the same
/// register value, and the memo cannot collapse them because they are genuinely
/// different sets. 3085's `"k1"` holds 397 operations, 199 of them gets, 20 windows
/// open at once at the widest; 4065's `"k0"` holds 438, 244 gets, 22 open. Measured
/// on 7127745, the search expanded 296 345 and 287 535 states before the 2 000 000
/// budget ran out; a throwaway copy with the budget raised decided 3085 at
/// 4 000 000 states and 4065 at 400 000 000. D-080 commits every read-only
/// candidate outright, keeping no branch point, and the two decide at 383 and 408
/// states — beside a worst key of 778 over seeds 0..1000.
///
/// The pin asserts the mechanism and not the green: each key must still hold the
/// window of concurrent reads that the reduction is what carries. The day a
/// schedule moves that window away the assertion says so, and the pin should be
/// re-audited against a seed that still reaches it rather than quietly kept.
///
/// D-215 moved both runs off the window: a leader that cannot count on its lease takes a
/// round for the read, and a server that has just started refuses its first pre-votes. No key
/// of either run has even eight operations open at once now. So both seeds run as they were
/// found ([`raft::run_as_found`]), where each window is asserted, and the window is asserted absent
/// from the server as it stands. Beside them stands seed 594, whose run on the server as it
/// stands has a window: 359 operations on `"k1"`, 178 of them gets, 15 open at once. It is the
/// wider of the two of seeds 0..1000 that do, and seed 317's has 13. (Seed 954 stood there until
/// D-231, which serves reads earlier. The window is as rare as before: two of a thousand then,
/// 954 and 747.)
///
/// D-249 moved seed 594 off its window: its "k1" has 227 operations now and three open at once.
/// A client that is refused waits out its pause before it sends again, so fewer operations are
/// open at once: 8 to 11 of them on 15 of seeds 0..1000, and on 33 before. None of these seeds
/// has twelve now, and two had. So seed 594 stands on the run before D-249 and D-250 as well,
/// and its window is asserted absent as things stand.
// D-221: the two seeds as they were found, and one that has the window as things stand.
// D-231: that one is seed 594.
// D-249, D-250: seed 594 as it was, and no window on it now.
#[test]
fn seeds_3085_and_4065_which_the_nightly_found_linearize_inside_the_budget() {
    let (least_ops, least_gets, least_open) = (300, 150, 12);
    let window = |report: &raft::Report, key: &str| {
        let ops: Vec<&ananke_sim::lin::Op> = report
            .history
            .ops
            .iter()
            .filter(|op| op.op.key().as_ref() == key.as_bytes())
            .collect();
        let gets = ops
            .iter()
            .filter(|op| matches!(op.op, ClientOp::Get { .. }))
            .count();
        (ops.len(), gets, most_open_at_once(&ops))
    };
    let reaches = |(ops, gets, open)| ops >= least_ops && gets >= least_gets && open >= least_open;
    for (seed, key, report) in [
        (3085u64, "k1", raft::run_as_found(3085, Variant::Correct)),
        (4065, "k0", raft::run_as_found(4065, Variant::Correct)),
        // D-249, D-250: on the run before them.
        (594, "k1", run_before_d_249(594, Variant::Correct)),
    ] {
        let now = raft::run(seed, Variant::Correct);
        now.check().unwrap();
        let now = window(&now, key);
        assert!(
            !reaches(now),
            "seed {seed} reaches the window again on the server as it stands ({now:?}): run the \
             pin there"
        );
        report.check().unwrap();
        let (ops, gets, open) = window(&report, key);
        assert!(
            reaches((ops, gets, open)),
            "seed {seed} no longer reaches the shape D-080's reduction decides: key {key:?} \
             holds {ops} operations, {gets} of them gets, {open} open at once, against the \
             {least_ops}/{least_gets}/{least_open} the pin was taken at; re-audit it against \
             a seed that does"
        );
    }
}

/// Whether some server took a snapshot at an index it had already taken: the
/// re-take D-043's variant rewrites one directory for, read from the takes the
/// fold paired rather than from the raw records (`retook_at_one_index` below
/// reads those, and the two agree).
fn took_an_index_twice(takes: &[raft::SnapshotTake]) -> bool {
    takes.iter().enumerate().any(|(n, take)| {
        takes[..n]
            .iter()
            .any(|earlier| earlier.server == take.server && earlier.index == take.index)
    })
}

/// Every store refusal a run traced. The pins that assert an *absence* of refusals
/// share this matcher, so that a slip narrowing it — a `server: 0` in the pattern, say,
/// where server ids run from 1 — cannot make one pin's absence assertion vacuous
/// without failing the non-vacuity assertion the other makes on the same matcher
/// (seed 132 below, where `IgnoreIncarnation` and the correct server do refuse).
fn refusals(report: &raft::Report) -> Vec<&TraceEvent> {
    report
        .records
        .iter()
        .map(|r| &r.event)
        .filter(|e| matches!(e, TraceEvent::RaftRefused { .. }))
        .collect()
}

/// The shape of seed 5909's wedge, asserted absent: no re-take lands under a live
/// stream that the follower then never installs, and the leader in force at the
/// last heal has at most one follower it could never count after it. Since
/// D-060's re-audit of `snapshot_takes` this is asserting something on every
/// seed: on the thousand, `SharedSnapshotDir` re-takes under a live stream on 180
/// and never installs after on 135 of them, against the correct server's 0.
fn assert_no_stream_wedge(report: &raft::Report) {
    let seed = report.seed;
    let variants = report.variants;
    let scrambling: Vec<_> = report
        .retakes_under_streams()
        .into_iter()
        .filter(|retake| !retake.installed_after)
        .collect();
    assert!(
        scrambling.is_empty(),
        "seed {seed} under {variants:?} re-takes under a live stream that never completes after \
         it: {scrambling:?}; the wedge's stream half is back, so pin it"
    );
    let uncounted = report.uncounted_after_heal();
    assert!(
        uncounted.len() < 2,
        "seed {seed} under {variants:?} leaves followers {uncounted:?} uncounted after the last \
         heal: the wedge is back, so pin it"
    );
}

/// Seed 132, which pinned the combined variant on the tree with D-056's send queue
/// alone, and what it does now that the key layout and the store's format record
/// (D-059, D-060) have moved every raft schedule again (see seed 164's pin): nothing.
/// The pair passes it, so does each half alone, and so does the correct server.
///
/// **No seed of the first thousand catches the pair on this tree, or either half of
/// it.** The search SHARD.md §12 asks for at such a move was run again over seeds
/// 0..1000 in release: `{IgnoreIncarnation, SharedSnapshotDir}` is caught on 0 of 1000,
/// `SharedSnapshotDir` alone on 0, `IgnoreIncarnation` alone on 0, and the correct
/// server on 0. So there is no seed to move this pin to, and the test asserts the
/// absence on the seed that held it, with the reason. `SharedSnapshotDir` asserts its
/// liveness catch only at the nightly's ten thousand (D-043, D-047, RAFT.md §5), which
/// is where the catch is asked for; its firing is asserted at every tier and is
/// undisturbed — a re-take at an index already taken on 525 of the thousand, and the
/// aimed arm reaching its stream on 153.
///
/// Why this seed reaches nothing: **no run of it takes any index twice**, so no
/// re-take can land under a live stream and the stream half's whole mechanism is out of
/// reach. It is not that nothing is taken — the runs take 32, 30, 35 and 36 snapshots —
/// but that each take's applied index is a
/// new one, so the variant's one-directory-per-index rewrite never lands on a
/// directory a stream is reading. (The pin said "takes no snapshot at all" until the
/// re-audit of `snapshot_takes` below: the fold it asked paired a take's record with a
/// checkpoint written at the same instant, and D-060 put an awaited write between the
/// two, so it answered empty everywhere. The assertion is now on the reason that is
/// true, and asserts it is not vacuous.)
///
/// Re-audited under D-069, which moved every raft schedule that serves a read (the read
/// is served at one engine version now, an extra engine read on the path). Every run of
/// the seed refuses server 2 at least once, where before D-069 the pair and the stream
/// half refused nothing, so `IgnoreIncarnation` has something to ignore here and the
/// pair's trace is no longer the stream half's record for record. D-042's half is
/// reached under the pair and only there, and harmlessly: leader 3 of term 13 had 335
/// acknowledged when server 2 was refused at 13.750549431 s, and of its 806 probes after
/// that 778 are rejected and none accepted, so server 2 is the one follower left
/// uncounted after the last heal. One uncounted follower is not the wedge, which needs
/// both. Under `SharedSnapshotDir` alone the same refusal at the same instant is reset
/// by the leader and re-seeded at 14.064495061 s; under `IgnoreIncarnation` alone (one
/// refusal, table 11 dropped) and under the correct server (two, tables 11 and 43)
/// nothing goes stale and nothing is uncounted. The test asserts each run's stale set
/// and uncounted set, and the fix — refusal, reset, re-seed — where the leader keeps
/// D-042's rule.
///
/// (With D-056's queue alone the pair was caught on 2 of 1000, seeds 132 and 848, both
/// by the liveness check, with `SharedSnapshotDir` alone caught on the same two with the
/// same messages; seed 132's wedge was eleven re-takes into `/raft/snap-220`, five of
/// them under live streams, and the duplicate-file loop D-043 names. Seed 680 held the
/// pin before the queue. Nor was a wedge that needs both ever seen: seed 5909's was
/// D-043's alone, above.)
///
/// Re-audited under D-221: D-215 moved every run of the seed, from the first pre-vote that a
/// server refuses just after its start, at 6.710 s under the pair. The refusals have changed
/// sides. The two runs that share one snapshot directory refuse server 3 now, from
/// 8.887160 s on, and the other two refuse nothing. So D-042's half is under the pair, on
/// server 3, which is stale and the one follower uncounted after the last heal; and the fix is
/// asserted under `SharedSnapshotDir` alone, whose leader keeps D-042's rule: server 3 is
/// refused, reset at 12.996268 s and re-seeded at 13.688096 s. The stream half is out of
/// reach as before. Over seeds 0..1000 the pair is caught on none.
///
/// D-231 moved the four runs, and the seed says the same with server 2 in the place of server 3.
/// The two runs that share one snapshot directory refuse it at 13.256303 s. Under the pair it is
/// stale, with 307 entries acknowledged to leader 3 of term 16, and the one follower uncounted.
/// Under `SharedSnapshotDir` alone it is reset at 13.264186 s and re-seeded at 13.676030 s. No
/// run takes an index twice now, so the stream half is one step further away. Over seeds 0..1000
/// the pair takes an index twice on 310, as before, and it is caught on none.
///
/// D-249 and D-250 moved the four runs, and every one of them refuses a store now. The correct
/// server and `IgnoreIncarnation` alone refuse server 3 at 11.024 s for a lost table, `SharedSnapshotDir`
/// alone refuses server 1 at 8.878 s and server 3 at 12.732 s and resets and re-seeds both, and the pair
/// refuses server 1 alone. No run leaves a stale progress or an uncounted follower, so D-042's
/// half is with seed 5909's pair, above, and no longer here.
///
/// D-254 moved the pair's run, which refuses server 2 as well now, so the four run as they were
/// before it ([`run_before_d_254`]).
// D-221: the refusals and D-042's half where D-215 has moved them.
// D-231: the same on server 2, and no index taken twice.
// D-249, D-250: every run refuses a store, and none leaves a stale progress.
// D-254: the four runs as they were before it.
#[test]
fn seed_132_which_pinned_the_combined_variant_before_the_layout_reaches_no_wedge() {
    let paired = run_before_d_254(
        132,
        Variants::of(&[Variant::IgnoreIncarnation, Variant::SharedSnapshotDir]),
    );
    let stream = run_before_d_254(132, Variant::SharedSnapshotDir);
    let incarnation = run_before_d_254(132, Variant::IgnoreIncarnation);
    let correct = run_before_d_254(132, Variant::Correct);
    for report in [&paired, &stream, &incarnation, &correct] {
        assert_eq!(
            report.check().err(),
            None,
            "seed 132 under {:?} is caught again: re-audit the pin, and whether the combined \
             variant should be pinned here once more",
            report.variants
        );
        // Why the stream half is out of reach: no index is taken twice (D-231), so nothing
        // is taken again under a live stream. Both are asserted, over takes that are asserted
        // to be there, since a fold that found no take at all would pass them silently
        // (D-060's re-audit). From D-078 to D-231 the two runs that share one directory per
        // index took an index twice, under no live stream.
        let takes = report.snapshot_takes();
        assert!(
            !takes.is_empty(),
            "seed 132 under {:?} takes no snapshot at all, so the claims below say nothing: \
             re-audit the pin and `snapshot_takes`",
            report.variants
        );
        assert!(
            !took_an_index_twice(&takes),
            "seed 132 under {:?} takes an index twice again, which is the first step of the \
             wedge's stream half: re-audit the pin",
            report.variants
        );
        assert!(
            report.retakes_under_streams().is_empty(),
            "seed 132 under {:?} re-takes under a live stream again ({:?}), so the wedge's \
             second half is reachable here: re-audit the pin",
            report.variants,
            report.retakes_under_streams()
        );
        assert_no_stream_wedge(report);
    }
    // Which servers each run refuses is asserted, so that the stale and uncounted sets asserted
    // empty below are empty for a reason and not for want of a refusal, and a move either way is
    // seen (CONTRIBUTING.md). Until D-249 the pair left server 2 stale and uncounted (D-231).
    for (report, servers) in [
        (&paired, &[1][..]),
        (&stream, &[1, 3]),
        (&incarnation, &[3]),
        (&correct, &[3]),
    ] {
        let refused: BTreeSet<u64> = refusals(report)
            .into_iter()
            .filter_map(|e| match e {
                TraceEvent::RaftRefused { server, .. } => Some(*server),
                _ => None,
            })
            .collect();
        assert_eq!(
            refused,
            servers.iter().copied().collect::<BTreeSet<u64>>(),
            "seed 132 under {:?} no longer refuses exactly servers {servers:?} ({:?}): re-audit \
             the pin and the refusal matcher",
            report.variants,
            refusals(report)
        );
        let stale: Vec<u64> = (1..=raft::SERVERS)
            .filter(|&s| report.stale_progress(s).is_some())
            .collect();
        assert_eq!(
            (stale, report.uncounted_after_heal()),
            (Vec::new(), BTreeSet::new()),
            "seed 132 under {:?} leaves a refused server's progress stale again, or a follower \
             uncounted after the last heal: assert D-042's half here once more",
            report.variants
        );
    }
    // And the fix, where the leader keeps D-042's rule: the refusal, the leader's reset and the
    // re-seed, on both servers that this run refuses.
    for server in [1, 3] {
        assert!(
            stream.refusal_reset_reseed(server).is_some(),
            "seed 132 under SharedSnapshotDir alone no longer refuses server {server}, resets the \
             leader's progress for it and re-seeds it: re-audit the pin"
        );
    }
}

/// Seed 680, which pinned the combined variant before D-056's send queue moved every
/// schedule, and what it does now, re-audited again on the tree with the key layout and
/// the store's format record (D-059, D-060), which moved every raft schedule once more
/// (see seed 164's pin): the pair, each half alone and the correct server all pass it,
/// and no run leaves both followers uncounted after the last heal, which the test
/// asserts, so the day the seed wedges again it says so.
///
/// The stream half's *shape* is reached here, and the test asserts it rather than
/// assumes its absence. Under `SharedSnapshotDir` and under the pair the seed takes 73
/// snapshots into 36 directories: 37 of them are at an index that server had already
/// taken — the variant's one directory per index, rewritten in place — and 7 of those
/// land under a live stream of that index to a follower, the first at 9.105796790 s
/// into `/raft/snap-152` under the stream to server 2 opened at 9.100938503 s. Every
/// one of the 7 is a stream the follower still installs afterwards, so none is the
/// wedge, which needs the stream never to complete. That is what
/// `assert_no_stream_wedge` asserts, and on this seed it is asserting something rather
/// than nothing. Under `IgnoreIncarnation` alone and under the correct server no index
/// is taken twice at all (37 and 42 takes, each into its own version directory), so
/// `SharedSnapshotDir` alone otherwise behaves as the correct server does on the only
/// refusal the seed has: server 3, refused at 17.852606007 s for lost state (table 11
/// dropped), has the leader's progress for it reset at 17.857397623 s and is re-seeded
/// at 18.117876106 s.
///
/// (The pin said "no run of this seed takes a snapshot at all" until D-060's re-audit
/// of `snapshot_takes`: the fold paired a take's record with a checkpoint written at
/// the same recorded instant, and D-060's checkpoint format record put an awaited write
/// between the two, so the fold answered empty on every seed and the assertion could
/// not fail. The mechanism was there all along.)
///
/// D-042's half is reached under the pair, and only there. Its leader, carrying
/// `IgnoreIncarnation`, does not reset: leader 2 of term 10 had 370 acknowledged when
/// server 3 was refused at that same 17.852606007 s, and of its 962 probes after it 940
/// are rejected and none accepted, so server 3 is the one follower left uncounted after
/// the last heal at 20.709 s. One uncounted follower is not the wedge, which needs both.
/// `IgnoreIncarnation` alone does not reach it: on its schedule server 3 is refused
/// twenty times over for a staging `CURRENT` that cannot be read, a refusal no leader's
/// progress outlives, and nothing goes stale. The correct server resets and re-seeds
/// server 3 after its own refusal at 12.162591955 s.
///
/// **Re-audited under D-078, which moves every schedule again** — a follower writes a
/// snapshot record and deletes log keys where it wrote and deleted nothing, so every
/// disk draw from the first compaction on is another draw. Both halves have left this
/// seed. No run of it takes an index twice now (29 to 41 takes a run, each into its own
/// version directory even under `SharedSnapshotDir`, whose one mutable directory per
/// index is never revisited), so nothing is re-taken under a live stream; and no run
/// leaves a follower uncounted after the last heal or a leader's progress stale, under
/// the pair or under either half. The test asserts both absences with their
/// non-vacuity — the takes are asserted non-empty, and server 3's refusals asserted
/// present under the runs whose leader's reset is asked about — so the day either half
/// comes back it says so and the pin can be upgraded (CONTRIBUTING.md).
///
/// **The search SHARD.md §12 asks for at such a move was run, and its answer goes to
/// the owner.** Over seeds 0..1000 in release on this tree the pair is caught on four —
/// 332, 796 and 848 by liveness and 847 by linearizability — and on *every one of them
/// `SharedSnapshotDir` alone is caught too*, so none is a wedge that needs both bugs.
/// The same search on the tree this branch is cut from (`ae75bdf`) finds one, seed 954,
/// and `SharedSnapshotDir` alone is caught there as well. So the pair has no wedge seed
/// in the first thousand either before or after D-078: the absence is not this change's
/// doing, and it is reported rather than papered over, since the pair is Phase 2's
/// control for a wedge that needs both bugs (D-045).
///
/// Re-audited under D-221: D-212 and D-219 moved the four runs, and D-042's half is back,
/// under `IgnoreIncarnation` alone, so it is pinned there. Server 1 is refused for lost state
/// at 7.999761 s, the leader never forgets what it had acknowledged, and server 1 is the one
/// follower uncounted after the last heal. The correct server has the same refusal at the same
/// instant, and its leader resets server 1 at 9.845493 s and re-seeds it at 10.024984 s. The
/// other two runs refuse server 3 at 13.323368 s as before: the stream half resets and
/// re-seeds it, and the pair leaves nothing stale. No run takes an index twice. The pair is
/// caught on none of seeds 0..1000 now, so it still has no wedge seed there.
///
/// D-231 moved the four runs, and all four refuse server 3 now. D-042's half is under both runs
/// that ignore the incarnation: server 3 is stale and the one follower uncounted after the last
/// heal, under leader 1 of term 7 with `IgnoreIncarnation` alone and under leader 1 of term 12
/// with the pair. The other two leaders reset server 3 and re-seed it, the correct one at
/// 9.191377 s and 9.321565 s. Server 1 takes one index twice under `SharedSnapshotDir` alone, 312
/// at 13.979 s, under no live stream. The pair is still caught on none of seeds 0..1000.
///
/// D-249 and D-250 moved the four runs, so what is said above stands on the runs before them.
/// As things stand the stream half is back and D-042's half is not. Leader 1 takes an index again
/// while it streams that index to server 2: 117 at 6.082 s and 134 at 7.146 s. Server 2 installs
/// neither. It takes again because its stream failed: a take at an index empties the directory that
/// the stream reads. D-250's rule holds back the takes that a leader makes of its own accord, and
/// these its streams ask for.
///
/// "As things stand" is the server before D-254 now ([`run_before_d_254`]). With D-254's rule the
/// pair takes 117 again under the stream and 134 no more.
// D-221: D-042's half under IgnoreIncarnation alone, on server 1.
// D-231: D-042's half on server 3, under the pair as well.
// D-249, D-250: two re-takes under a stream that installs nothing, and no wedge.
// D-254: the same two on the runs before it.
#[test]
fn seed_680_which_pinned_the_combined_variant_before_d056_no_longer_wedges() {
    // D-249, D-250: before D-254 the stream half is back. Under a shared directory leader 1 takes
    // index 117 again and then index 134, each while it streams that index to server 2, which
    // installs neither. Nobody is stale or uncounted on any of the four runs, so there is no wedge.
    for variants in [
        Variants::of(&[Variant::IgnoreIncarnation, Variant::SharedSnapshotDir]),
        Variants::from(Variant::SharedSnapshotDir),
        Variants::from(Variant::IgnoreIncarnation),
        Variants::from(Variant::Correct),
    ] {
        let report = run_before_d_254(680, variants);
        let ignores = variants.contains(Variant::IgnoreIncarnation);
        let shares = variants.contains(Variant::SharedSnapshotDir);
        let under = report.retakes_under_streams();
        let retakes: Vec<_> = under
            .iter()
            .map(|r| (r.leader, r.follower, r.index, r.same_dir, r.installed_after))
            .collect();
        let expected = [(1, 2, 117, true, false), (1, 2, 134, true, false)];
        assert_eq!(
            (
                report.check().err(),
                took_an_index_twice(&report.snapshot_takes()),
                retakes.as_slice()
            ),
            (None, shares, if shares { &expected[..] } else { &[] }),
            "seed 680 under {variants:?} is caught, or its re-takes have moved: {under:?}"
        );
        if !shares {
            assert_no_stream_wedge(&report);
        }
        let stale: Vec<u64> = (1..=raft::SERVERS)
            .filter(|&s| report.stale_progress(s).is_some())
            .collect();
        assert_eq!(
            (stale, report.uncounted_after_heal()),
            (Vec::new(), BTreeSet::new()),
            "seed 680 under {variants:?} leaves a progress stale, or a follower uncounted after \
             the last heal: assert D-042's half here once more"
        );
        assert!(
            refusals(&report)
                .iter()
                .any(|e| matches!(e, TraceEvent::RaftRefused { server: 3, .. })),
            "seed 680 under {variants:?} refuses server 3 no more, so nothing above is about a \
             refused server: re-audit the pin"
        );
        assert_eq!(
            report.refusal_reset_reseed(3).is_some(),
            !ignores,
            "seed 680 under {variants:?}: whether the leader resets its progress for server 3 and \
             re-seeds it has moved: re-audit the pin"
        );
    }

    // The runs before D-249 and D-250.
    for variants in [
        Variants::of(&[Variant::IgnoreIncarnation, Variant::SharedSnapshotDir]),
        Variants::from(Variant::SharedSnapshotDir),
        Variants::from(Variant::IgnoreIncarnation),
        Variants::from(Variant::Correct),
    ] {
        let report = run_before_d_249(680, variants);
        assert_eq!(
            report.check().err(),
            None,
            "seed 680 under {variants:?} is caught again: re-audit the pin, and whether it \
             should pin the combined variant once more"
        );
        // What the stream half reaches on this seed, asserted per variant: the
        // re-take at an index already taken and the streams it lands under, where
        // the variant is carried, and neither where it is not.
        let takes = report.snapshot_takes();
        assert!(
            !takes.is_empty(),
            "seed 680 under {variants:?} takes no snapshot at all: every claim below is \
             vacuous, so re-audit the pin and `snapshot_takes`"
        );
        // D-231: `SharedSnapshotDir` alone takes one index twice, and no run takes one again
        // under a live stream, which is what the stream half needs. Both are asserted, over
        // takes asserted non-empty just above, so neither goes vacuous.
        let ignores = variants.contains(Variant::IgnoreIncarnation);
        let shares = variants.contains(Variant::SharedSnapshotDir);
        assert_eq!(
            took_an_index_twice(&takes),
            shares && !ignores,
            "seed 680 under {variants:?}: which runs take an index twice has moved ({takes:?}): \
             re-audit the pin"
        );
        let under = report.retakes_under_streams();
        assert!(
            under.is_empty(),
            "seed 680 under {variants:?} re-takes under a live stream ({under:?}) again: the \
             shape this pin asserts the absence of is back, so pin it rather than the absence"
        );
        // D-042's half: one refused follower's progress left stale, and that follower alone
        // uncounted after the last heal, wherever the leader ignores the incarnation (D-231).
        let expected: &[u64] = if ignores { &[3] } else { &[] };
        let uncounted: Vec<u64> = report.uncounted_after_heal().into_iter().collect();
        assert_eq!(
            uncounted, expected,
            "seed 680 under {variants:?} no longer leaves exactly {expected:?} uncounted after \
             the last heal: re-audit the pin"
        );
        let stale: Vec<u64> = (1..=raft::SERVERS)
            .filter(|&s| report.stale_progress(s).is_some())
            .collect();
        assert_eq!(
            stale, expected,
            "seed 680 under {variants:?} no longer leaves exactly {expected:?} stale: re-audit \
             the pin"
        );
        // The server that each run refuses.
        let server = 3;
        if ignores {
            // That the leader never resets means nothing unless the server is refused at all,
            // and `refusal_reset_reseed` answers `None` to both.
            let refused: Vec<&TraceEvent> = refusals(&report)
                .into_iter()
                .filter(|e| matches!(e, TraceEvent::RaftRefused { server: s, .. } if *s == server))
                .collect();
            assert!(
                !refused.is_empty(),
                "seed 680 under {variants:?} no longer refuses server {server} at all, so the absence \
                 below says nothing about the leader's progress: re-audit the pin"
            );
            assert!(
                report.refusal_reset_reseed(server).is_none(),
                "seed 680 under {variants:?}: the leader as built forgot a refused follower's \
                 progress, which is the fix the variant turns off: re-audit the pin"
            );
        } else {
            // D-042's fix, under the correct server and under the stream half alone:
            // the refusal, the leader's reset and the re-seed.
            assert!(
                report.refusal_reset_reseed(server).is_some(),
                "seed 680 under {variants:?} no longer refuses server {server}, resets the leader's \
                 progress for it and re-seeds it: re-audit the pin"
            );
        }
        assert_no_stream_wedge(&report);
    }
}

/// The thousand-seed premerge's seed 687, on b0e13e8: server 3's engine open
/// dropped SST 1 — it held sequence numbers 1..98 of the state machine — and the
/// store was refused with `LostState { dropped: [1] }`, traced at 7.9209 s as
/// RAFT.md §3 and D-025 require. Seven milliseconds later the refused server's own
/// engine flushed the memtable the recovery had replayed: table 4, then manifest 5
/// listing tables 2, 3 and 4 with table 1 forgotten, `CURRENT` switched to it, and
/// log segment 2 deleted. The evidence of the loss was laundered away. No leader
/// existed for the next 5.4 s, so no re-seed came; the schedule crashed server 3
/// at 13.32 s and restarted it at 13.53 s, the open found a self-consistent store,
/// removed `000001.sst` as an orphan and opened clean — `RaftRecovered { applied:
/// 185, last_index: 189 }`, no refusal and no install — and a voter with a hole in
/// its state machine rejoined and began pre-voting. State machine safety reported
/// the restatement whose log does not hold the index 1 it claimed to have applied.
/// A refusal is now recorded in the store's marker before anything else and
/// refuses every later open until an install replaces the store, and the refused
/// engine is quiesced (D-044).
///
/// Re-audited under D-069, which moved every raft schedule that serves a read (the read
/// is served at one engine version now, an extra engine read on the path), on top of the
/// key layout and the store's format record (D-059, D-060) before it (see seed 164's
/// pin). The two halves have swapped since that audit, and the test asserts each where
/// it is and, with the reason, absent where it is not.
///
/// **The fix's half is here now, on server 3**, and the test asserts it record by
/// record: the open at 19.024651157 s drops table 34, which the manifest lists; the
/// engine is quiesced at 19.061652101 s, "the recovery lost writes in the middle of the
/// state", with the refusal written into the store's marker before anything else; the
/// schedule restarts the node at 19.083 s; and that open is refused at 19.093731093 s on
/// the durable mark, naming the loss it recorded. Between the quiesce and the leader's
/// install, adopted at 19.318300999 s, nothing on that node writes a manifest, switches
/// `CURRENT`, deletes a log segment or opens the store clean — the quiesced engine does
/// no work (D-044) — so there is nothing for state machine safety to report and the run
/// passes. (An earlier refusal of the same server, at 17.211872454 s, is for a log that
/// stops at a bad checksum, damage the start finds rather than a recovery losing state.)
///
/// **The bug's half is not here**, and the test asserts the absence with its reason: no
/// engine on the run as built reports lost state at all, so there is no refusal for a
/// flush to launder, and `Fault::CrashRefused` lands on no refused server. The variant's
/// catch was pinned on seed 102, the first of the thousand seeds to reach it under D-069.
///
/// (Before D-069 the halves were the other way about on this seed: as built, server 1
/// was refused for lost state over table 44 at 18.109367393 s and crashed twice while
/// refused without the loss ever being laundered, and under the correct server nothing
/// was dropped at all. With D-056's queue alone the seed reached both halves, as built
/// over table 28 from 16.504 s and under the correct server over table 56 from
/// 19.101 s. Before the queue it reached neither.)
///
/// **Re-audited under D-078**, which moves every schedule again — a follower writes a
/// snapshot record and deletes log keys where it wrote and deleted nothing. The fix's
/// half is still here and is still asserted record by record, but it has moved to
/// **server 1** and its last step has changed. The open at 18.853009241 s drops table
/// 74, the engine is quiesced at 18.876708665 s, the schedule restarts the node at
/// 18.896 s, and that open drops table 74 again at 18.936568683 s, quiesces again at
/// 18.954351937 s and refuses the store at 18.958974816 s — **for the loss it found
/// itself**, `the engine's recovery lost state: dropped tables [74]`, not for the mark
/// the first refusal wrote. The mark is not what this run now shows surviving a crash;
/// what it shows is the quiesce, the restart and a second refusal of the same store,
/// which is the part of D-044 this seed still reaches. That the marker survives a crash
/// is shown on the same run by the earlier refusal of the same server at
/// 16.730362789 s, `the directory carries the RAFT-STORE marker and a CURRENT that
/// cannot be read`: the marker is there at a later start. Both are asserted, and the
/// refusal-on-the-mark shape is asserted *absent after the quiesce*, with this reason,
/// so the day the second open stops finding the loss itself and falls back on the mark
/// the pin says so and can be upgraded.
///
/// The bug's half is still not here, asserted as before. Its own pin, seed 102, has lost
/// the mechanism too — see D-078, which reports that to the owner.
///
/// **D-219 moved the seed off both halves.** From 3.614 s on, where server 1 has just stepped
/// down and no longer campaigns at its next tick, it is another run, and nothing refuses a
/// store on it, correct or as built. So the pin runs the seed as it was found
/// ([`raft::run_as_found`]) and asserts all of the above there, and asserts on the server as it
/// stands that no store is refused for lost state. What the fix does on the server as it
/// stands is seed 5's pin, below.
///
/// **D-231 moved the seed back onto both halves**, on server 3, so the server as it stands is
/// asserted to show them. As built, the open at 17.264 s drops table 18 and the store is refused
/// for lost state at 17.288 s. The schedule crashes the refused server twice. Each open after that
/// drops tables 18 and 19 and stops at a damaged log, so the loss is never laundered and the run
/// passes, and an install replaces the store at 17.778 s. The correct server drops table 18 and
/// quiesces the engine at 16.669 s. It goes down before that refusal is traced, and the start that
/// refuses the store, at 16.818 s, does so on a marker of which nothing can be read
/// ([`refused_on_its_marker_after_a_loss`]). The run as found stays.
///
/// D-249 and D-250 moved the run again. Its three refusals as built and its two under the
/// correct server are for damaged files, and no recovery loses state. So both halves of D-231
/// stand on the run before the two, and the absence is asserted on the run as it stands. A
/// server that is started again after such a loss is as common as before, 198 of seeds 0..1000
/// as built and 197.
// D-221: the seed as it was found.
// D-231: both halves on the server as it stands.
// D-249, D-250: no loss on the run as it stands.
#[test]
// PROPOSED(D-078): a follower compacts its log to its own applied index.
fn seed_687_which_the_premerge_found_stays_green() {
    use ananke_env::NodeId;
    let node = Some(NodeId::new(1));
    let lost_state = |report: &raft::Report| -> Vec<(u64, ananke_env::Instant)> {
        report
            .records
            .iter()
            .filter_map(|r| match &r.event {
                TraceEvent::RaftRefused { server, reason } if reason.starts_with(LOST_STATE) => {
                    Some((*server, r.at))
                }
                _ => None,
            })
            .collect()
    };

    // D-249, D-250: as things stand no store of the seed is refused for lost state, as built or not,
    // so there is no loss that could be forgotten.
    for variant in [Variant::RefusalNotDurable, Variant::Correct] {
        let now = raft::run(687, variant);
        now.check().unwrap();
        assert!(
            !refusals(&now).is_empty(),
            "seed 687 under {variant:?} refuses no store at all, so the absence below says nothing: \
             re-audit the pin"
        );
        let lost = lost_state(&now);
        assert!(
            lost.is_empty() && now.restarts_after_lost_state_refusal().is_empty(),
            "seed 687 under {variant:?} refuses a store for lost state again on the server as it \
             stands ({lost:?}): run the pin there"
        );
    }

    // D-231: on the run before D-249 and D-250 the seed reaches both halves, on server 3. As built,
    // up to the laundering: no open of that store succeeds, and an install replaces it.
    let now = run_before_d_249(687, Variant::RefusalNotDurable);
    let at = ananke_env::Instant::from_nanos(17_288_212_432);
    assert_eq!(
        (now.check().err(), lost_state(&now)),
        (None, vec![(3, at)]),
        "seed 687 as built is caught, or no longer refuses server 3 alone for lost state, on the \
         run before D-249: re-audit the pin"
    );
    assert!(
        crashes_while_refused(&now) > 0 && !now.restarts_after_lost_state_refusal().is_empty(),
        "seed 687 as built no longer crashes the refused server and starts it again on the run \
         before D-249: re-audit the pin"
    );
    let opened = now.records.iter().find(|r| {
        r.at > at
            && matches!(
                r.event,
                TraceEvent::RaftRecovered { server: 3, .. }
                    | TraceEvent::RaftAdopted { server: 3, .. }
            )
    });
    assert!(
        !opened.is_some_and(|r| matches!(r.event, TraceEvent::RaftRecovered { .. })),
        "seed 687 as built opens the store that lost state again before an install replaces it, on \
         the run before D-249, so the loss may be laundered: {opened:?}; re-audit the pin"
    );
    let now = run_before_d_249(687, Variant::Correct);
    now.check().unwrap();
    refused_on_its_marker_after_a_loss(&now, 3, "the marker itself cannot be read");

    // The bug's half, absent with its reason: nothing is dropped, so no engine reports
    // lost state and there is no refusal for a flush to launder.
    let built = raft::run_as_found(687, Variant::RefusalNotDurable);
    assert_eq!(
        built.check().err(),
        None,
        "seed 687 as built no longer passes: re-audit the pin"
    );
    let refused_as_built = lost_state(&built);
    assert!(
        refused_as_built.is_empty(),
        "seed 687 as built refuses a server for lost state again ({refused_as_built:?}): the \
         laundered store may be reachable here, so pin the mechanism — state machine safety \
         reporting the restatement"
    );
    assert_eq!(
        crashes_while_refused(&built),
        0,
        "seed 687 as built crashes a refused server again, which is the fault the bug's half \
         needs: re-audit the pin"
    );
    assert!(
        built.restarts_after_lost_state_refusal().is_empty(),
        "seed 687 as built restarts a server after a refusal for lost state again: re-audit \
         the pin"
    );

    // Server 1 quiesces the damaged engine. After the restart its next open finds the
    // loss again and refuses the store. The engine does no work between the quiesce
    // and that refusal.
    let correct = raft::run_as_found(687, Variant::Correct);
    assert_eq!(
        correct.check().err(),
        None,
        "seed 687 under the correct server no longer passes: re-audit the pin"
    );
    let dropped: Vec<u64> = correct
        .records
        .iter()
        .filter_map(|r| match r.event {
            TraceEvent::SstDropped { number, .. } => Some(number),
            _ => None,
        })
        .collect();
    // PROPOSED(D-078): a follower's compaction moved the disk draws, so the recovery
    // that loses writes here now drops table 74 twice — once at each of the two starts
    // the seed makes on that store — where it dropped tables 21 and 34 before. What the
    // pin needs of this is that the recovery really lost tables, which is what quiesces
    // the engine below; the numbers are asserted so a run that stops losing any says so.
    assert_eq!(
        dropped,
        vec![74, 74],
        "seed 687 under the correct server no longer drops table 74 twice: {dropped:?}; \
         re-audit the pin"
    );
    let quiesced = correct
        .records
        .iter()
        .find(|r| r.node == node && matches!(r.event, TraceEvent::EngineQuiesced { .. }))
        .map(|r| r.at)
        .expect(
            "seed 687 under the correct server no longer quiesces server 1's engine over a \
             recovery that lost writes: re-audit the pin",
        );
    // PROPOSED(D-078): the second open finds the loss itself, so it refuses for lost
    // state rather than on the mark the first refusal wrote. The mark's own survival
    // across a crash is shown by the earlier refusal of the same store, asserted below.
    let refused_again = correct
        .records
        .iter()
        .find(|r| {
            r.at > quiesced
                && matches!(&r.event, TraceEvent::RaftRefused { server: 1, reason }
                    if reason.starts_with(LOST_STATE))
        })
        .map(|r| r.at)
        .expect(
            "seed 687 under the correct server no longer refuses server 1's store again after \
             the quiesce: re-audit the pin",
        );
    assert!(
        !correct.records.iter().any(|r| {
            r.at > quiesced
                && matches!(&r.event, TraceEvent::RaftRefused { server: 1, reason }
                    if reason.contains("the RAFT-STORE marker says this store lost state"))
        }),
        "seed 687 under the correct server refuses server 1's store on the durable mark after \
         the quiesce again: pin that, which is the stronger statement, rather than the second \
         open finding the loss itself"
    );
    // The marker does survive a crash on this run, shown by the earlier refusal of the
    // same store at a later start: the absence just above is of the mark's *lost state*
    // clause, not of the marker being read at all.
    assert!(
        correct.records.iter().any(|r| {
            r.at < quiesced
                && matches!(&r.event, TraceEvent::RaftRefused { server: 1, reason }
                    if reason.contains(STORE_MARKER))
        }),
        "seed 687 under the correct server no longer refuses server 1's store on a marker it \
         finds at a start, so the absence above says nothing about the marker: re-audit the pin"
    );
    let restarted = correct.records.iter().any(|r| {
        r.at > quiesced
            && r.at < refused_again
            && matches!(r.event, TraceEvent::NodeRestarted { .. })
    });
    assert!(
        restarted,
        "seed 687 under the correct server no longer restarts the node between the quiesce at \
         {quiesced:?} and the second refusal at {refused_again:?}, so the refusal is the same \
         open's: re-audit the pin"
    );
    let worked = correct.records.iter().any(|r| {
        r.at > quiesced
            && r.at < refused_again
            && r.node == node
            && matches!(
                r.event,
                TraceEvent::ManifestWritten { .. }
                    | TraceEvent::CurrentSwitched { .. }
                    | TraceEvent::WalSegmentDeleted { .. }
                    | TraceEvent::RaftRecovered { server: 1, .. }
            )
    });
    assert!(
        !worked,
        "seed 687 under the correct server writes a manifest, switches CURRENT, deletes a log \
         segment or opens server 1's store clean between the quiesce at {quiesced:?} and the \
         refusal at {refused_again:?}: the quiesced engine is doing work (D-044); re-audit \
         the pin"
    );
}

/// What the store's marker says at a refusal on it, if `reason` is such a refusal's. Any marker
/// that is not exactly a whole store's refuses the store, because a crash can cut short the write
/// that marks a loss (D-044). So the words after the refusal tell what was left of the mark: the
/// loss, a part of it, or nothing that can be read. The last can also be a whole store's marker
/// that the disk damaged.
// D-231
fn marker_says(reason: &str) -> Option<&str> {
    reason
        .split_once("the RAFT-STORE marker says this store lost state, recorded at the refusal: ")
        .map(|(_, recorded)| recorded)
}

/// D-044's fix on `server`, as a trace shows it. The recovery drops a table, the engine is
/// quiesced, and the loss is written into the store's marker before anything else. The server
/// goes down and starts again, and its store is refused on that marker, which says `mark`
/// ([`marker_says`]). Between the quiesce and that refusal the engine does no work and nothing
/// opens the store.
// D-231: shared by the pins of seeds 102, 158 and 687.
fn refused_on_its_marker_after_a_loss(report: &raft::Report, server: u64, mark: &str) {
    refused_on_its_marker_after_a_loss_from(report, server, 0, mark);
}

/// [`refused_on_its_marker_after_a_loss`] for the first loss after the record at `start`: a server whose
/// store was re-seeded after an earlier loss may lose its state again.
// D-279
fn refused_on_its_marker_after_a_loss_from(
    report: &raft::Report,
    server: u64,
    start: usize,
    mark: &str,
) {
    let (seed, records) = (report.seed, &report.records);
    let on = |r: &TraceRecord| r.node.map(|at| u64::from(at.get())) == Some(server);
    let next = |from: usize, what: &str, is: &dyn Fn(&TraceRecord) -> bool| {
        from + records[from..].iter().position(is).unwrap_or_else(|| {
            panic!("seed {seed} no longer has {what} on server {server}: re-audit the pin")
        })
    };
    let dropped = next(start, "a table that its recovery drops", &|r| {
        on(r) && matches!(r.event, TraceEvent::SstDropped { .. })
    });
    let quiesced = next(dropped, "an engine quiesced after it", &|r| {
        on(r) && matches!(r.event, TraceEvent::EngineQuiesced { .. })
    });
    let restarted = next(
        quiesced,
        "a restart after that",
        &|r| matches!(r.event, TraceEvent::NodeRestarted { node } if u64::from(node.get()) == server),
    );
    let on_a_mark = |r: &TraceRecord| match &r.event {
        TraceEvent::RaftRefused { server: of, reason } if *of == server => {
            marker_says(reason).map(str::to_owned)
        }
        _ => None,
    };
    let marks: Vec<String> = records.iter().filter_map(on_a_mark).collect();
    let refused = next(
        restarted,
        &format!("a refusal on a mark that says {mark:?} (its marks: {marks:?})"),
        &|r| on_a_mark(r).as_deref() == Some(mark),
    );
    let worked = records[quiesced..refused].iter().find(|r| {
        on(r)
            && matches!(
                r.event,
                TraceEvent::ManifestWritten { .. }
                    | TraceEvent::CurrentSwitched { .. }
                    | TraceEvent::WalSegmentDeleted { .. }
                    | TraceEvent::RaftRecovered { .. }
                    | TraceEvent::RaftReseeded { .. }
            )
    });
    assert_eq!(
        worked, None,
        "seed {seed}'s quiesced engine on server {server} does work before the refusal on the \
         mark (D-044), or an install replaced the store"
    );
}

/// D-044's fix on the server as it stands, where seed 687 did not reach it under D-221: server 2's
/// recovery loses state, the engine is quiesced and the store refused, the schedule restarts the
/// server, and the next open is refused on the mark that the first refusal wrote. Between the
/// two refusals the quiesced engine does no work. This is the stronger half that seed 687 lost
/// under D-078, where the second open found the loss itself.
///
/// Seed 5 held this pin until D-231 moved its run: no store is refused on it now. The first of
/// seeds 0..1000 that reaches it is seed 10, on the same server. 60 of them do, where 50 did. The
/// words that this test looked for until then fit a marker that cannot be read as well
/// ([`marker_says`]). It asks for the mark of the loss itself now.
///
/// D-249 and D-250 moved both seeds. Seed 5 refuses the stores of servers 1 and 2 now and seed
/// 10 those of servers 1 and 3, and none of them on the mark of a loss. The pin stands on seed
/// 4: server 2 is refused for a lost table at 11.716 s, starts again at 11.740 s and is refused
/// on its mark at 11.750 s. 78 of seeds 0..1000 have such a refusal, and 62 before.
///
/// **D-279 moved seed 4**, which runs as it was before that rule. Seed 2 stands beside it as things
/// stand: server 1 is refused for lost state at 16.571 s, starts again at 16.582 s and is refused on its
/// mark at 16.593 s. It is the lowest of 70 in the first thousand.
// D-221: the durable mark, pinned on a seed that reaches it.
// D-231: that seed is 10.
// D-249, D-250: that seed is 4.
// D-279: seed 4 as it was, and seed 2.
#[test]
fn seed_5_a_quiesced_store_is_refused_again_on_its_durable_mark() {
    for seed in [5, 10] {
        let now = raft::run(seed, Variant::Correct);
        now.check().unwrap();
        let refused = refusals(&now);
        assert!(
            !refused.is_empty(),
            "seed {seed} refuses no store at all, so the absence below says nothing: re-audit the \
             pin"
        );
        assert!(
            !refused
                .iter()
                .any(|e| matches!(e, TraceEvent::RaftRefused { reason, .. }
                if marker_says(reason).is_some_and(|mark| mark.starts_with(LOST_STATE)))),
            "seed {seed} refuses a store on its durable mark again on the server as it stands: see \
             whether the pin fits there: {refused:?}"
        );
    }

    // D-279: seed 4 before it, and the lowest of 70 in the first thousand as things stand.
    for (report, server) in [
        (run_before_d_279(4, Variant::Correct), 2),
        (raft::run(2, Variant::Correct), 1),
    ] {
        report.check().unwrap();
        let (seed, records) = (report.seed, &report.records);
        let on = |r: &TraceRecord| r.node.map(|at| u64::from(at.get())) == Some(server);
        let refused = |r: &TraceRecord, why: &str| matches!(&r.event, TraceEvent::RaftRefused { server: of, reason } if *of == server && reason.contains(why));
        let next = |from: usize, what: &str, is: &dyn Fn(&TraceRecord) -> bool| {
            from + records[from..].iter().position(is).unwrap_or_else(|| {
                panic!("seed {seed} no longer has {what}: pin another seed that reaches the mark")
            })
        };
        let lost = next(0, "a refusal of the server for lost state", &|r| {
            refused(r, LOST_STATE)
        });
        assert!(
            records[..lost]
                .iter()
                .any(|r| on(r) && matches!(r.event, TraceEvent::EngineQuiesced { .. })),
            "seed {seed} refuses server {server} for lost state without a quiesced engine"
        );
        let restarted = next(
            lost,
            "a restart of it after that",
            &|r| matches!(r.event, TraceEvent::NodeRestarted { node } if u64::from(node.get()) == server),
        );
        let again = next(
            restarted,
            "a second refusal on the mark",
            &|r| matches!(&r.event, TraceEvent::RaftRefused { server: of, reason } if *of == server && marker_says(reason).is_some_and(|mark| mark.starts_with(LOST_STATE))),
        );
        let worked = records[lost..again].iter().find(|r| {
            on(r)
                && matches!(
                    r.event,
                    TraceEvent::ManifestWritten { .. }
                        | TraceEvent::CurrentSwitched { .. }
                        | TraceEvent::WalSegmentDeleted { .. }
                        | TraceEvent::RaftRecovered { .. }
                        | TraceEvent::RaftReseeded { .. }
                )
        });
        assert_eq!(
            worked, None,
            "seed {seed}'s quiesced engine does work between the two refusals (D-044), or an install \
         replaced the store"
        );
    }
}

/// Seed 1885 of the ten-thousand-seed nightly (run 34711427220, on 14c3e17): the
/// correct server failed with *pre-vote: server 1 raised its term from 8 to 10
/// while isolated from 15.203 s to 17.112 s*. The protocol held. Server 2's
/// RequestVote of term 10 was delivered to server 1 at 15.200469 s, and server 1's
/// step took it there — adopting term 10 and granting the vote — 2.53 ms before a
/// `Fault::RetakeUnderStream` partition cut it off at 15.203 s. The step's persist
/// became durable 48 µs after the partition, and because a node traces a step's
/// events only once they are durable (D-026), the `RaftTerm` record landed inside
/// the window. No message from a server reached server 1 until the heal. The check
/// read the record's time as the moment of the rise.
///
/// Every record now carries both times (D-047): `at`, when it was traced
/// and so when what it reports was durable, and `decided`, when the step behind it
/// was taken. The pre-vote check is about why a term moved, so it reads the
/// decision time. The test asserts the mechanism, not just green: the rise straddles
/// the isolation's start — decided before it, traced inside it — with no delivery to
/// the server in the window; the check by durability time still fails with the
/// nightly's message word for word; the same check by decision time passes; and so
/// does the whole check. The schedule was the nightly's until D-056.
///
/// D-056's send queue moved the schedule, and the key layout and the store's format
/// record (D-059, D-060) moved it again (see seed 164's pin); the seed still does not
/// reach the straddle, which the test asserts ([`assert_straddle_gone`]): the partition
/// aimed by `Fault::RetakeUnderStream` does not isolate server 1 at 15.203 s, none of
/// the run's seven isolations begins then — server 1's are at 2.334, 4.663, 6.623 and
/// 17.664 s — server 1 is in term 9 across that stretch, having raised it at
/// 10.89669058 s and not again until 17.425724973 s, and no term change of any server
/// straddles any isolation's start. The run passes. The directed term-raise schedule
/// still reaches D-047's straddle, asserted on its seed 1 above, and every sweep
/// asserts every catch decision time removes (D-051).
#[test]
fn seed_1885_which_the_nightly_failed_on_a_trace_timestamp_no_longer_straddles_an_isolation() {
    let report = raft::run(1885, Variant::Correct);
    assert_straddle_gone(
        &report,
        "pre-vote: server 1 raised its term from 8 to 10 while isolated from Instant(15.203s) to Instant(17.112s)",
        false,
    );
    report.check().unwrap();
}

/// Seed 2023 of the same nightly, the same gap: the correct server failed with
/// *pre-vote: server 1 raised its term from 13 to 14 while isolated from 19.22 s to
/// 20.822 s*. Server 3's AppendEntries of term 14 was delivered to server 1 and
/// stepped at 19.217879 s, 2.12 ms before the partition; the adopted term was
/// durable and traced 671 µs inside the window, and nothing from a server reached
/// server 1 until the heal. The test asserted what seed 1885's did (D-047).
///
/// D-056's send queue moved the schedule and the key layout and the store's format
/// record (D-059, D-060) moved it again (see seed 164's pin): none of the run's seven
/// isolations begins at 19.22 s. Server 1 is cut off from 19.37 s to 20.972 s instead,
/// and keeps term 13 through the whole of it — set at 18.341754321 s and not raised
/// until 20.988476092 s, 16.5 ms after the heal — so no term change straddles that
/// isolation's start, or any other's. The test asserts the absence, as seed 1885's
/// does, and the run passes.
#[test]
fn seed_2023_which_the_nightly_failed_on_a_trace_timestamp_no_longer_straddles_an_isolation() {
    let report = raft::run(2023, Variant::Correct);
    assert_straddle_gone(
        &report,
        "pre-vote: server 1 raised its term from 13 to 14 while isolated from Instant(19.22s) to Instant(20.822s)",
        false,
    );
    report.check().unwrap();
}

/// The nightly's eleven variant catches of the same gap (run 34711427220): four of
/// `IgnoreIncarnation`'s and seven of `SharedSnapshotDir`'s, every one the pre-vote
/// check reading a trace timestamp and none either bug. Ten are a term adopted from
/// a RequestVote or an AppendEntries whose step came before the isolation and whose
/// record came after it; seed 5203's is a candidacy, decided on a granting
/// PreVoteResponse before the isolation and traced, with its persisted term and
/// vote, inside it. No message from a server reached the isolated server inside the
/// window on any of them. Each is asserted for that reason (D-047): the
/// straddle, no delivery in the window, the durability-time check failing with the
/// nightly's message, and the decision-time check passing. None of the eleven now
/// reports a pre-vote violation; each run's verdict is printed.
///
/// None of the eleven reaches the straddle on the tree with the key layout and the
/// store's format record (D-059, D-060), which moved every raft schedule again after
/// D-056's send queue had (see seed 164's pin), and the pin asserts its absence with the
/// reason ([`assert_straddle_gone`]): on no run does a term change straddle an
/// isolation's start, and every run passes. The isolation the nightly named still
/// comes on the same two of them, on the same server at the same instants — seed 5203's
/// server 2 from 12.369 s and seed 6691's server 1 from 17.298 s — and the server keeps
/// its term through it, only pre-voting; on the other nine the leader-relative fault that
/// made it lands elsewhere. The day a straddle returns on any, the absence assertion
/// fails and the pin can be upgraded back to [`assert_rise_straddles_the_isolation`].
///
/// Two of the eleven, `IgnoreIncarnation`'s seeds 2509 and 5990, had already moved
/// away under D-049: the leader under D-042's bug stepped down on check quorum —
/// seed 2509's leader 2 of term 12 at 14.547925798 s leaving server 3 uncounted, seed
/// 5990's leader 3 of term 11 at 13.944738313 s leaving server 2 — before the
/// isolation the straddle was at. Neither reaches that state on this tree, and under
/// D-069, which moved every raft schedule that serves a read, neither does seed 1252,
/// which held it on the tree before: seed 3087, the third of `IgnoreIncarnation`'s
/// four, is the one that does now. The test asserts which runs have such a step-down
/// rather than that none has, so that a move either way is seen. The
/// run still passes: a step-down leaving a follower uncounted is the leader as built
/// doing what D-042 describes, not a violation of a check. (Seed 2509 is the one that has it
/// since D-212, D-221. Since D-231 seeds 2509, 3087 and 5203 have it. Seed 5203's leader keeps
/// D-042's rule. What it leaves uncounted is server 3, which has refused its store since 8.225 s
/// for a manifest that cannot be read: the answers of a refused server do not count, D-049.)
///
/// D-249 and D-250 moved the runs once more. Still no term change straddles an isolation's
/// start on any of them, and every run passes. Seed 6691's named isolation comes again and seed
/// 5203's no longer does. The three runs that step a leader down with a follower uncounted are
/// seeds 3863, 4713 and 6691 now, all under `SharedSnapshotDir`, whose leader keeps D-042's
/// rule: the follower has refused its store.
///
/// D-254 moved some of them again: seed 6691 steps no leader down with a follower uncounted under
/// it. The eleven run as they were before it ([`run_before_d_254`]).
// D-249, D-250, D-254: the runs between the first two and the third.
#[test]
fn the_nightlys_eleven_variant_catches_of_the_trace_timestamp_gap_are_not_catches() {
    type Pair = (u64, Variant, (u64, u64, u64, &'static str), &'static str);
    let pairs: [Pair; 11] = [
        (
            1252,
            Variant::IgnoreIncarnation,
            (3, 10, 11, "follower"),
            "pre-vote: server 3 raised its term from 10 to 11 while isolated from Instant(20.16625s) to Instant(22.33725s)",
        ),
        (
            2509,
            Variant::IgnoreIncarnation,
            (1, 12, 13, "follower"),
            "pre-vote: server 1 raised its term from 12 to 13 while isolated from Instant(14.859s) to Instant(16.412s)",
        ),
        (
            3087,
            Variant::IgnoreIncarnation,
            (3, 10, 11, "follower"),
            "pre-vote: server 3 raised its term from 10 to 11 while isolated from Instant(17.701s) to Instant(20.034s)",
        ),
        (
            5990,
            Variant::IgnoreIncarnation,
            (1, 11, 12, "follower"),
            "pre-vote: server 1 raised its term from 11 to 12 while isolated from Instant(14.448s) to Instant(16.741s)",
        ),
        (
            1176,
            Variant::SharedSnapshotDir,
            (3, 14, 15, "follower"),
            "pre-vote: server 3 raised its term from 14 to 15 while isolated from Instant(18.29s) to Instant(20.536s)",
        ),
        (
            2407,
            Variant::SharedSnapshotDir,
            (3, 10, 11, "follower"),
            "pre-vote: server 3 raised its term from 10 to 11 while isolated from Instant(15.314s) to Instant(17.394s)",
        ),
        (
            3863,
            Variant::SharedSnapshotDir,
            (2, 10, 11, "follower"),
            "pre-vote: server 2 raised its term from 10 to 11 while isolated from Instant(18.222s) to Instant(20.706s)",
        ),
        (
            4713,
            Variant::SharedSnapshotDir,
            (3, 13, 14, "follower"),
            "pre-vote: server 3 raised its term from 13 to 14 while isolated from Instant(18.797s) to Instant(20.433s)",
        ),
        (
            5203,
            Variant::SharedSnapshotDir,
            (2, 11, 12, "candidate"),
            "pre-vote: server 2 raised its term from 11 to 12 while isolated from Instant(12.369s) to Instant(13.319s)",
        ),
        (
            6691,
            Variant::SharedSnapshotDir,
            (1, 13, 14, "follower"),
            "pre-vote: server 1 raised its term from 13 to 14 while isolated from Instant(17.298s) to Instant(18.322s)",
        ),
        (
            9670,
            Variant::SharedSnapshotDir,
            (3, 12, 13, "follower"),
            "pre-vote: server 3 raised its term from 12 to 13 while isolated from Instant(26.809s) to Instant(29.254s)",
        ),
    ];
    // D-056: the two whose named isolation still comes, on the same server at the
    // same instants. D-231: seed 6691's no longer does.
    // D-249, D-250: seed 5203's no longer does, and seed 6691's does again.
    const KEPT: [u64; 1] = [6691];
    // D-060's layout moved the schedules again: one of the eleven now steps a leader
    // down leaving a follower uncounted, the state D-049 recorded on 2509 and 5990.
    // PROPOSED(D-069) moved them once more, and it was a different one: seed 3087's
    // run had the step-down and seed 1252's no longer did.
    // PROPOSED(D-078) moved them once more and **none of the eleven has it now**: the
    // list is empty and asserted empty, so the day a run of these eleven steps a leader
    // down leaving a follower uncounted this test says which.
    // D-221: seed 2509's run has it again since D-212 moved it. Leader 2 steps down in
    // term 7 at 9.040 s and in term 8 at 16.052 s, server 3 uncounted both times.
    // D-231: three runs have it. In seed 2509's leader 3 of term 10 steps down at 16.378 s with
    // server 1 uncounted, in seed 3087's leader 3 of term 7 at 21.640 s with server 2, and in
    // seed 5203's leader 1 of term 8 at 9.366 s with server 3.
    // D-249, D-250: three others have it now, all under SharedSnapshotDir. In seed 3863's leader 1 of
    // term 8 steps down at 10.354 s with server 3 uncounted, in seed 4713's leader 2 of term 12 at
    // 10.241 s with server 1, and in seed 6691's leader 3 of term 13 at 17.335 s with server 1.
    const UNCOUNTED_STEP_DOWN: [u64; 3] = [3863, 4713, 6691];
    let outcomes = sweep(pairs.len() as u64, |i| {
        let (seed, variant, _, original) = pairs[usize::try_from(i).expect("small")];
        let report = run_before_d_254(seed, variant);
        assert_straddle_gone(&report, original, KEPT.contains(&seed));
        let uncounted = report.has(
            |e| matches!(e, TraceEvent::RaftQuorumLost { uncounted, .. } if !uncounted.is_empty()),
        );
        assert_eq!(
            uncounted,
            UNCOUNTED_STEP_DOWN.contains(&seed),
            "seed {seed} under {variant:?}: whether a leader steps down leaving a follower \
             uncounted has moved (found {uncounted}); re-audit the pin"
        );
        (seed, variant, VariantOutcome::reported(report.check()))
    });
    assert_decided(outcomes.iter().map(|(_, _, outcome)| outcome));
    for (seed, variant, outcome) in &outcomes {
        eprintln!("seed {seed} under {variant:?}: {:?}", outcome.violation());
        assert_eq!(
            outcome,
            &VariantOutcome::Passed,
            "seed {seed} under {variant:?}: the run no longer passes the check outright"
        );
    }
}

/// Issue #33: the sweeps' assertions on a removed catch, run on every catch the
/// ten-thousand-seed nightlies removed. Runs 34749071877 (on 9b5995d) and
/// 34852980174 (on a8656e8) printed 28 removed catches between them — 27 pre-vote
/// catches and one timer catch, `ResetTimerOnAnyRpc` on seed 5153 — each with the
/// words the check by durability time used, which are the words here. Each pair is
/// run on this tree through [`checked`], whose assertions are the ones every sweep
/// makes: a removed pre-vote catch matched to a term change straddling the start
/// of the isolation the catch names (D-047's, or D-050's received before it), and
/// a removed timer catch matched to a reset of the flagged server that the replay
/// counts, decided by the flag and traced after it.
///
/// On the tree with the key layout and the store's format record (D-059, D-060), which
/// moved every raft schedule again after D-056's send queue had (see seed 164's pin),
/// none of the 28 runs has its catch to remove, which is asserted, so the day one
/// reaches it again this test runs the assertion on it; until then each run still goes
/// through [`checked`], so a catch decision time removes on any of them meets the
/// sweeps' assertions, and no catch may be added.
///
/// Re-audited under D-069, which moved every raft schedule that serves a read (the read
/// is served at one engine version now, an extra engine read on the path). On six of
/// them the isolation the catch named still comes, on the same server at the same
/// instants (seeds 5203, 6691, 5051, 5879, 5918 and 2578), and the server keeps its term
/// through it; on the other 21 pre-vote catches the leader-relative fault lands
/// elsewhere. Seed 5153's own timer gap is gone with its schedule; what the replay by
/// durability time finds there now is three other gaps on a run the timer bound is not
/// asked of at all, which is asserted. Every run passes the check but three, each caught
/// over its own variant's bug and none over a record's time, which `checked` asserts and
/// which this test asserts one by one: seed 2305 under `SnapshotWithoutCurrentLast` by
/// state machine safety, server 3 recovering an applied index of 282 whose log does not
/// hold index 281 — the streamed `CURRENT` written before the repair; seed 6717 under
/// `ResetTimerOnAnyRpc` by the timer check, the rule that variant is written for; and
/// seed 9557 under `AdoptionAsBuilt` by committed-entries-stay, server 2 truncating from
/// index 1, which is the shape D-041's seed 6325 describes. (Before D-069 only seed
/// 2305 was caught, at applied index 288 over index 279.)
/// (With D-056's queue alone, six kept their isolation and seed 6717 under
/// `ResetTimerOnAnyRpc` was the one catch, by the timer check; before the queue, 26 of
/// the 28 were removed here in the nightlies' words and passed, `IgnoreIncarnation` on
/// seeds 2509 and 5990 having moved under D-049.)
///
/// D-249 and D-250 moved the runs once more. Five of the nightlies' isolations still come, on
/// seeds 6691, 5051, 5879, 5918 and 6717, and the server keeps its term through each. Five runs
/// are caught now, each over its own variant's bug, and none over a record's time.
///
/// D-254 moved some of them again: under it seed 2305 is still caught by state machine safety, with
/// other numbers. All of them run as they were before it ([`run_before_d_254`]).
// D-249, D-250, D-254: the runs between the first two and the third.
#[test]
// PROPOSED(D-051): a removed catch is asserted against the isolation or the flag it
// names.
fn the_nightlies_removed_catches_meet_the_sweeps_assertions() {
    type Removed = (u64, Variant, &'static str);
    const REMOVED: [Removed; 28] = [
        (
            1885,
            Variant::Correct,
            "pre-vote: server 1 raised its term from 8 to 10 while isolated from Instant(15.203s) to Instant(17.112s)",
        ),
        (
            2023,
            Variant::Correct,
            "pre-vote: server 1 raised its term from 13 to 14 while isolated from Instant(19.22s) to Instant(20.822s)",
        ),
        (
            1252,
            Variant::IgnoreIncarnation,
            "pre-vote: server 3 raised its term from 10 to 11 while isolated from Instant(20.16625s) to Instant(22.33725s)",
        ),
        (
            2509,
            Variant::IgnoreIncarnation,
            "pre-vote: server 1 raised its term from 12 to 13 while isolated from Instant(14.859s) to Instant(16.412s)",
        ),
        (
            3087,
            Variant::IgnoreIncarnation,
            "pre-vote: server 3 raised its term from 10 to 11 while isolated from Instant(17.701s) to Instant(20.034s)",
        ),
        (
            5990,
            Variant::IgnoreIncarnation,
            "pre-vote: server 1 raised its term from 11 to 12 while isolated from Instant(14.448s) to Instant(16.741s)",
        ),
        (
            1176,
            Variant::SharedSnapshotDir,
            "pre-vote: server 3 raised its term from 14 to 15 while isolated from Instant(18.29s) to Instant(20.536s)",
        ),
        (
            2407,
            Variant::SharedSnapshotDir,
            "pre-vote: server 3 raised its term from 10 to 11 while isolated from Instant(15.314s) to Instant(17.394s)",
        ),
        (
            3863,
            Variant::SharedSnapshotDir,
            "pre-vote: server 2 raised its term from 10 to 11 while isolated from Instant(18.222s) to Instant(20.706s)",
        ),
        (
            4713,
            Variant::SharedSnapshotDir,
            "pre-vote: server 3 raised its term from 13 to 14 while isolated from Instant(18.797s) to Instant(20.433s)",
        ),
        (
            5203,
            Variant::SharedSnapshotDir,
            "pre-vote: server 2 raised its term from 11 to 12 while isolated from Instant(12.369s) to Instant(13.319s)",
        ),
        (
            6691,
            Variant::SharedSnapshotDir,
            "pre-vote: server 1 raised its term from 13 to 14 while isolated from Instant(17.298s) to Instant(18.322s)",
        ),
        (
            9670,
            Variant::SharedSnapshotDir,
            "pre-vote: server 3 raised its term from 12 to 13 while isolated from Instant(26.809s) to Instant(29.254s)",
        ),
        (
            2627,
            Variant::ResetTimerOnAnyRpc,
            "pre-vote: server 3 raised its term from 7 to 8 while isolated from Instant(14.425s) to Instant(16.654s)",
        ),
        (
            4426,
            Variant::ResetTimerOnAnyRpc,
            "pre-vote: server 1 raised its term from 11 to 12 while isolated from Instant(23.3235s) to Instant(25.1915s)",
        ),
        (
            4814,
            Variant::ResetTimerOnAnyRpc,
            "pre-vote: server 3 raised its term from 11 to 15 while isolated from Instant(12.111s) to Instant(13.177s)",
        ),
        (
            5051,
            Variant::ResetTimerOnAnyRpc,
            "pre-vote: server 3 raised its term from 5 to 6 while isolated from Instant(9.058s) to Instant(10.103s)",
        ),
        (
            5153,
            Variant::ResetTimerOnAnyRpc,
            "timers: server 2 heard from no leader of its term and granted no vote since Instant(7.864918384s) and had not campaigned by Instant(8.265321611s)",
        ),
        (
            5879,
            Variant::ResetTimerOnAnyRpc,
            "pre-vote: server 2 raised its term from 11 to 12 while isolated from Instant(13.358s) to Instant(14.312s)",
        ),
        (
            5918,
            Variant::ResetTimerOnAnyRpc,
            "pre-vote: server 3 raised its term from 7 to 8 while isolated from Instant(9.532s) to Instant(10.475s)",
        ),
        (
            6717,
            Variant::ResetTimerOnAnyRpc,
            "pre-vote: server 3 raised its term from 7 to 9 while isolated from Instant(9.057s) to Instant(10.127s)",
        ),
        (
            1929,
            Variant::AdoptionAsBuilt,
            "pre-vote: server 1 raised its term from 12 to 13 while isolated from Instant(17.879s) to Instant(20.093s)",
        ),
        (
            2578,
            Variant::AdoptionAsBuilt,
            "pre-vote: server 2 raised its term from 10 to 11 while isolated from Instant(8.024s) to Instant(9.106s)",
        ),
        (
            2698,
            Variant::AdoptionAsBuilt,
            "pre-vote: server 2 raised its term from 8 to 9 while isolated from Instant(13.667s) to Instant(15.228s)",
        ),
        (
            5859,
            Variant::AdoptionAsBuilt,
            "pre-vote: server 2 raised its term from 10 to 11 while isolated from Instant(16.983s) to Instant(19.363s)",
        ),
        (
            9557,
            Variant::AdoptionAsBuilt,
            "pre-vote: server 3 raised its term from 9 to 10 while isolated from Instant(15.0055s) to Instant(17.3035s)",
        ),
        (
            2305,
            Variant::SnapshotWithoutCurrentLast,
            "pre-vote: server 2 raised its term from 7 to 8 while isolated from Instant(19.377s) to Instant(21.605s)",
        ),
        (
            6366,
            Variant::ApplyBeforeCommit,
            "pre-vote: server 2 raised its term from 11 to 13 while isolated from Instant(9.677s) to Instant(10.784s)",
        ),
    ];
    // D-056's queue and then the key layout and the format record (D-060) moved every
    // schedule away from its catch; these keep the isolation the catch named.
    // PROPOSED(D-069) moved them once more: seed 5918 keeps its isolation now, where
    // it did not before, and the other five are unchanged.
    // PROPOSED(D-078) moved the schedules again: seed 5918's isolation of server 3 from
    // 9.532 s is gone and seed 4814's of server 3 from 12.111 s has come back, so six of
    // the 28 still hold the isolation their catch named, a different six.
    // D-221: D-215 took seed 4814's isolation of server 3 away again, so five hold it.
    // D-231: seeds 4814 and 5918 have theirs back and seed 6691 has lost it, so six hold it.
    // D-249, D-250: seeds 5203, 4814 and 2578 lost theirs, seeds 6691 and 6717 have it again.
    const KEPT: [u64; 5] = [6691, 5051, 5879, 5918, 6717];
    let runs = sweep(REMOVED.len() as u64, |i| {
        let (seed, variant, was) = REMOVED[usize::try_from(i).expect("small")];
        let report = run_before_d_254(seed, variant);
        if was.starts_with("pre-vote: ") {
            assert_straddle_gone(&report, was, KEPT.contains(&seed));
        }
        let moved = Mutex::new(MovedSeeds::default());
        let outcome = VariantOutcome::reported(checked(&report, &moved));
        let moved = moved.into_inner().unwrap();
        // D-056, then D-060: seed 5153's own timer gap, asserted gone from the replay
        // by durability time, with what that replay does find beside it.
        let gaps = report.timer_gaps_by(TimerResets::ALL, RecordTime::Durable);
        let names_the_nightlys = gaps.iter().any(|gap| gap.violation() == was);
        let asked = report.uniform() && report.majority_up();
        (
            seed,
            variant,
            was,
            outcome,
            moved.removed,
            moved.added,
            (gaps.len(), names_the_nightlys, asked),
        )
    });
    assert_decided(runs.iter().map(|(_, _, _, outcome, ..)| outcome));
    for (seed, variant, was, outcome, removed, added, gaps) in &runs {
        let (durable_gaps, names_the_nightlys, asked) = *gaps;
        for (_, line) in removed {
            eprintln!("seed {seed} under {variant:?}: removed: {line}");
        }
        assert_eq!(
            added,
            &Vec::new(),
            "seed {seed} under {variant:?}: a catch was added"
        );
        let removes_it = removed.iter().any(|(_, line)| line.starts_with(was));
        assert!(
            !removes_it,
            "seed {seed} under {variant:?} removes the nightly's catch again: upgrade the test to \
             assert it removed, and the run passing"
        );
        eprintln!("seed {seed} under {variant:?}: {:?}", outcome.violation());
        if *seed == 5153 {
            // The key layout and the format record (D-060) moved this schedule, and the
            // read's move to the server that serves it (D-069) moved it again: the count
            // below was five stretches before that and three after it.
            // PROPOSED(D-078) moves it once more — a follower writes a snapshot record
            // and deletes log keys where it wrote and deleted nothing — and the run is
            // **four** stretches now and the timer bound *is* asked of it, its schedule
            // being uniform and its majority up, so the first of the four is a catch:
            // the variant's own rule, caught where the rule is written for it. The
            // nightly's own gap is still gone from the replay by durability time and
            // decision time still removes nothing, which is why nothing is removed here;
            // the catch itself is asserted below, with the other runs caught over their
            // own bug.
            assert!(
                durable_gaps > 0 && !names_the_nightlys && asked && removed.is_empty(),
                "seed 5153 under {variant:?}: the replay by durability time finds \
                 {durable_gaps} gaps, the nightly's own among them: {names_the_nightlys}; the \
                 timer bound is asked of the run: {asked}; decision time removed {} catches; \
                 re-audit the pin",
                removed.len()
            );
        }
        // PROPOSED(D-069): three of the 28 were caught, each by its own variant's
        // bug on a schedule the read's move redrew, and none by a check reading a
        // record's time — `checked` above asserts that decision time removes nothing
        // on any of them. Each catch is asserted, so a move either way is seen.
        // PROPOSED(D-078) moved them once more, and it is four now and a different
        // set: seed 9557 under `AdoptionAsBuilt` passes outright, seed 5153 under
        // `ResetTimerOnAnyRpc` and seed 6366 under `ApplyBeforeCommit` are caught over
        // their own variants' bugs where they were not, and seeds 2305 and 6717 keep
        // their catch with the numbers the moved schedules give.
        let own_bug: Option<&str> = match (*seed, *variant) {
            // D-249, D-250: five are caught now, each over its own variant's bug. Seeds 2305 and
            // 9557 passed since D-231 and D-078, and the other three have new numbers.
            // The streamed `CURRENT` is written before the repair, so an applied index is
            // recovered whose log entry is not there.
            (2305, Variant::SnapshotWithoutCurrentLast) => Some(
                "seed 2305: state machine safety: server 2 recovered an applied index of 272 in \
                 group 2 but its log does not hold index 264",
            ),
            // The adoption as built loses the copied store, the shape of D-041's seed 6325.
            (9557, Variant::AdoptionAsBuilt) => Some(
                "seed 9557: committed entries stay: server 1 truncated group 2 from index 1 with \
                 commit index 237",
            ),
            // Entries handed to the apply task before any commit index reaches them, applied
            // differently on two servers.
            (6366, Variant::ApplyBeforeCommit) => Some(
                "seed 6366: state machine safety: index 122 of group 2 was applied as term 4 \
                 payload 0xecfa4752513f6021 on one server and term 5 payload \
                 0xaf63bd4c8601b7df on server 2",
            ),
            // The timer variant's own catch, the rule it is written for. Seed 5153's gap is one of
            // its own and not the nightly's, which is gone (D-078).
            (5153, Variant::ResetTimerOnAnyRpc) => Some(
                "seed 5153: timers: server 1's replica of range 2 heard from no leader of its \
                 term and granted no vote since Instant(4.315225921s) and had not campaigned \
                 by Instant(4.715915988s)",
            ),
            (6717, Variant::ResetTimerOnAnyRpc) => Some(
                "seed 6717: timers: server 3's replica of range 2 heard from no leader of its \
                 term and granted no vote since Instant(4.467800453s) and had not campaigned \
                 by Instant(4.86909066s)",
            ),
            _ => None,
        };
        if let Some(expected) = own_bug {
            assert!(
                outcome.violation().is_some_and(|v| v.starts_with(expected)),
                "seed {seed} under {variant:?} is no longer caught over its own bug with \
                 `{expected}`: {outcome:?}; re-audit the pin"
            );
        } else {
            assert_eq!(
                outcome,
                &VariantOutcome::Passed,
                "seed {seed} under {variant:?}: the run no longer passes the check"
            );
        }
    }
}

/// A pin of the trace-timestamp gap (D-047) whose seed D-056's send queue moved away
/// from it, asserted absent with its reason: no term change on the run straddles the
/// start of any isolation, whether decided before it and traced inside it or received
/// before it and decided inside it, so the pre-vote check by durability time finds
/// nothing either and decision time has nothing to remove. `original` is the catch the
/// pin was made for; when `kept`, the isolation it names still comes, on the same
/// server at the same instants, and the server keeps its term through it, and
/// otherwise that server is not isolated from that instant. The day a
/// straddle returns this fails, and the pin can be upgraded back to
/// [`assert_rise_straddles_the_isolation`].
// PROPOSED(D-056): the pinned seeds re-audited on the moved schedules.
fn assert_straddle_gone(report: &raft::Report, original: &str, kept: bool) {
    let (seed, variants) = (report.seed, report.variants);
    let instant = |after: &str| {
        let text = original
            .split(after)
            .nth(1)
            .and_then(|rest| rest.split("s)").next())
            .expect("the catch names its isolation");
        let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
        let nanos = format!("{fraction:0<9}");
        ananke_env::Instant::from_nanos(
            whole.parse::<u64>().expect("whole seconds") * 1_000_000_000
                + nanos.parse::<u64>().expect("nanoseconds"),
        )
    };
    let server: u64 = original
        .split("server ")
        .nth(1)
        .and_then(|rest| rest.split(' ').next())
        .and_then(|id| id.parse().ok())
        .expect("the catch names its server");
    let (from, until) = (instant("from Instant("), instant("to Instant("));
    assert_eq!(
        (
            report.isolation_term_straddles(),
            report.isolation_received_straddles()
        ),
        (Vec::new(), Vec::new()),
        "seed {seed} under {variants:?} straddles an isolation again: upgrade the pin for \
         `{original}`"
    );
    assert_eq!(
        report.isolation_keeps_the_term_by(RecordTime::Durable),
        Ok(()),
        "seed {seed} under {variants:?}: the pre-vote check by durability time flags a window \
         again: re-audit the pin for `{original}`"
    );
    if kept {
        assert!(
            report.isolations.contains(&(server, from, until)),
            "seed {seed} under {variants:?} no longer isolates server {server} from {from:?} to \
             {until:?}: re-audit the pin"
        );
    } else {
        assert!(
            !report
                .isolations
                .iter()
                .any(|&(s, f, _)| s == server && f == from),
            "seed {seed} under {variants:?} isolates server {server} from {from:?} again: \
             re-audit the pin for `{original}`"
        );
    }
}

/// The trace-timestamp gap on one run (D-047): the run holds `count` term rises
/// that straddle the start of their server's isolation, each with no message from a
/// server delivered to that server in the window, and the first — `rise` names its
/// (server, term before, term after, role) — decided before the isolation began and
/// traced inside it, with no message from a server delivered to that server in the
/// window; the pre-vote check by durability time fails with `original`, the
/// nightly's message, and the same check by decision time passes. Returns the
/// straddle, so a pin can tie its decision time to the message the step took.
fn assert_rise_straddles_the_isolation(
    report: &raft::Report,
    count: usize,
    rise: (u64, u64, u64, &str),
    original: &str,
) -> raft::TermStraddle {
    let (seed, variants) = (report.seed, report.variants);
    let straddles = report.isolation_term_straddles();
    let [straddle, ..] = straddles.as_slice() else {
        panic!(
            "seed {seed} under {variants:?} no longer has a term rise straddling an isolation's \
             start: re-audit the pin"
        );
    };
    assert_eq!(
        straddles.len(),
        count,
        "seed {seed} under {variants:?} no longer has {count} term rises straddling an \
         isolation's start: {straddles:?}; re-audit the pin"
    );
    for other in &straddles {
        assert!(
            other.decided < other.from
                && other.from <= other.at
                && other.at <= other.until
                && other.deliveries == 0,
            "seed {seed} under {variants:?}: a straddle is not decided before its isolation and \
             traced inside it with nothing delivered in the window: {other:?}"
        );
    }
    assert_eq!(
        (
            straddle.server,
            straddle.before,
            straddle.term,
            straddle.role
        ),
        rise,
        "seed {seed} under {variants:?} straddles with another rise: {straddle:?}"
    );
    assert!(
        straddle.decided < straddle.from
            && straddle.from <= straddle.at
            && straddle.at <= straddle.until,
        "seed {seed} under {variants:?}: the rise does not straddle the isolation: {straddle:?}"
    );
    assert_eq!(
        straddle.deliveries, 0,
        "seed {seed} under {variants:?}: a server's message reached the isolated server in the \
         window, so the rise may be the protocol's: {straddle:?}"
    );
    eprintln!(
        "seed {seed} under {variants:?}: server {} term {} -> {} ({}) decided {:?} before the \
         isolation at {:?}, traced {:?} after it",
        straddle.server,
        straddle.before,
        straddle.term,
        straddle.role,
        straddle.from.duration_since(straddle.decided),
        straddle.from,
        straddle.at.duration_since(straddle.from)
    );
    assert_eq!(
        report.isolation_keeps_the_term_by(RecordTime::Durable),
        Err(original.to_owned()),
        "seed {seed} under {variants:?}: the pre-vote check by durability time no longer fails \
         the way the nightly did"
    );
    assert_eq!(
        report.isolation_keeps_the_term_by(RecordTime::Decided),
        Ok(()),
        "seed {seed} under {variants:?}: the pre-vote check by decision time fails"
    );
    assert_eq!(
        report.moved_by_decision_time(&report.check()),
        Some(Moved::Lost(original.to_owned())),
        "seed {seed} under {variants:?}: the sweeps' report of what decision time moved does not \
         name this run as the catch it removed"
    );
    straddle.clone()
}

/// How many rounds the directed scenario of issue #32 runs per seed (D-050).
const TERM_RAISE_TRIES: u64 = 8;

/// Issue #32, the open case of D-047, aimed at (D-050): a message raising a
/// server's term delivered before an isolation begins and taken by a step inside
/// it, because the server was still awaiting a persist when the message arrived.
/// No correct-server seed of the ten-thousand-seed nightlies reached it, so the
/// directed scenario builds it: each round a transfer's campaign sends the third
/// server a RequestVote of a higher term, and that server is cut off the moment the
/// message is delivered ([`Fault::IsolateOnTermRaise`]).
///
/// The check by decision time flags such a change, since its step is inside the
/// window; the check [`raft::Report::check`] makes reads the receipt the server
/// records on it and excuses it. On every seed the correct server passes the whole
/// check, and every such change is asserted for its reason: received at or before
/// the isolation's start and decided inside the window, no message from a server
/// delivered to the server in the window, a message of the new term delivered to it
/// at the receipt, and the check by decision time flagging an isolation the check by
/// cause does not. The count of the seeds that reach the shape is printed.
///
/// Since D-250 a leader takes no write while it hands over, so the third server seldom has one to
/// make durable when the campaign reaches it. The shape is on 230 of 10,000 seeds since then, and
/// was on 2,956 before, so it is asserted here from a thousand seeds on. The server that still
/// takes writes has a test of its own beside this one, where every tier reaches the shape.
// D-254: the two halves.
#[test]
fn a_term_change_stepped_inside_an_isolation_from_a_message_received_before_it_is_excused() {
    let reached = term_raises("", Variant::Correct);
    assert!(
        reached > 0 || released_seeds() < 1000,
        "no seed reached a term change stepped inside an isolation from a message received \
         before it"
    );
}

/// The test above on a server whose leader goes on taking writes while it hands over, as every
/// server did until D-250. The third server has one to make durable on about three seeds in ten
/// when the campaign reaches it, so every tier asserts the shape here.
// D-254
#[test]
fn a_term_change_stepped_inside_an_isolation_is_excused_where_a_leader_writes_and_hands_over() {
    let reached = term_raises(
        ", a leader that takes writes while it hands over",
        Variant::WritesDuringAHandOver,
    );
    assert!(
        reached > 0,
        "no seed reached a term change stepped inside an isolation from a message received \
         before it, though writes go on during the transfer"
    );
}

/// Runs the directed schedule of issue #32 on every seed and holds each run to what the two tests
/// above say. How many seeds reach the shape. `server` says in the output which server it was.
fn term_raises(server: &str, variants: impl Into<Variants>) -> usize {
    let variants = variants.into();
    // PROPOSED(D-051): on this schedule most runs hold a catch reading decision
    // time removes, so each run goes through the sweeps' `checked` and its
    // assertions meet hundreds of real removals at every tier.
    let moved = Mutex::new(MovedSeeds::default());
    let per_seed = sweep(released_seeds(), |seed| {
        let report = raft::run_with(
            seed,
            raft::Schedule::term_raise_behind_a_step(TERM_RAISE_TRIES),
            variants,
        );
        let received = report.isolation_received_straddles();
        for s in &received {
            assert_received_straddle(&report, s);
        }
        let verdict = checked(&report, &moved);
        if verdict.is_err() {
            let which = if server.is_empty() { "" } else { "-writes" };
            write_trace(&format!("raft-term-raise{which}-{seed}"), &report.jsonl());
        }
        let first = received.first().map(|s| {
            format!(
                "seed {seed}: server {} {}->{} ({}) received {:?}, isolated from {:?} to {:?}, \
                 decided {:?} into it, traced at {:?}, at the receipt {:?}",
                s.server,
                s.before,
                s.term,
                s.role,
                s.received,
                s.from,
                s.until,
                s.decided.duration_since(s.from),
                s.at,
                s.causes
            )
        });
        (
            first,
            received.len(),
            report.isolations.len(),
            report.isolation_term_straddles().len(),
            verdict,
        )
    });
    let reached = per_seed.iter().filter(|(_, n, ..)| *n > 0).count();
    let changes: usize = per_seed.iter().map(|(_, n, ..)| n).sum();
    let isolations: usize = per_seed.iter().map(|(_, _, i, ..)| i).sum();
    let decided: usize = per_seed.iter().map(|(_, _, _, d, _)| d).sum();
    eprintln!(
        "term raised behind a step (D-050){server}: the shape on {reached} of {} seeds, {changes} \
         changes in {isolations} isolations; {decided} rises decided before an isolation and \
         traced inside it (D-047)",
        released_seeds()
    );
    for line in per_seed
        .iter()
        .filter_map(|(first, ..)| first.as_ref())
        .take(10)
    {
        eprintln!("  {line}");
    }
    print_moved(&format!("{variants:?} on the term-raise schedule"), moved);
    let failures: Vec<&String> = per_seed
        .iter()
        .filter_map(|(.., verdict)| verdict.as_ref().err())
        .collect();
    assert!(failures.is_empty(), "{variants:?} fails: {failures:?}");
    reached
}

/// Seed 1 of the directed schedule, which pinned D-050's shape below from D-056's send
/// queue until the key layout and the store's format record (D-059, D-060) moved every
/// raft schedule again (see seed 164's pin). On this tree it does not reach that shape,
/// which the test asserts: no term change on the run was received before an isolation
/// and stepped inside it. What it reaches instead is the other side of the same
/// boundary: in every one of its five isolations, cut as a RequestVote of a higher term
/// reaches a server, the server's step takes the message before the watch's slice ends
/// and the isolation begins, and only the step's persist, and so its record, falls
/// inside the window — D-047's straddle, which the nightly's seeds 1885 and 2023 were
/// pinned for before D-056 moved them away. So the seed now pins D-047's mechanism on
/// the directed schedule, asserted as those seeds' pins asserted it: five rises decided
/// before their isolations' starts and traced inside them, none with a server's message
/// delivered in the window; the first, server 2's from term 1 to 2, decided 3.153 µs
/// before its isolation at 1.21785 s at the delivery of server 1's RequestVote of term
/// 2, and traced 2.758 ms into it; the check by durability time failing with that
/// window's words; the check by decision time passing; and the whole check green.
/// Seed 4 below reaches D-050's shape again and asserts it.
///
/// Re-audited under D-069, which moved every raft schedule that serves a read (the read
/// is served at one engine version now, an extra engine read on the path): the fifth
/// isolation, server 1's from 6.90976 s, straddles too, where it did not before. The
/// first four are unchanged, instant for instant, and so is the first, which this test
/// names.
///
/// Re-audited again under D-078, which moves every schedule once more — a follower
/// writes a snapshot record and deletes log keys where it wrote and deleted nothing.
/// The seed still reaches D-047's shape and not D-050's, so this pin keeps asserting
/// the same mechanism; what has moved is how many windows reach it. **Seven** of the
/// run's isolations straddle now, not five, and the first is server 2's from term 1 to
/// 2, decided 9.447 µs before its isolation at **1.24716 s** and traced 1.297 ms into
/// it, at the delivery of server 1's **AppendEntries** of term 2 rather than its
/// RequestVote. The count and the first are both asserted, as before.
///
/// D-215 moved the run at 1.231 s, where a leader that can no longer count on its lease takes
/// a round for a read. The mechanism is as before: still seven isolations straddle, and the
/// first is still server 2's from term 1 to 2 at server 1's AppendEntries, decided 5.938 µs
/// before its isolation at **1.24263 s** and traced 3.158 ms into it.
///
/// D-231 moved the run. The mechanism is as before: five isolations straddle, and the first is
/// server 2's from term 1 to 2, at server 1's RequestVote now, decided 2.594 µs before its
/// isolation at **2.01675 s** and traced 1.204 ms into it.
///
/// D-249 and D-250 moved the run. Seven of its rises straddle an isolation's start now, where
/// five did. The first is server 2's from term 1 to term 2, decided 556 ns before the isolation
/// at 1.234 s and traced 2.655 ms after it. Such a rise is as common as before: every one of
/// seeds 0..1000 has one.
///
/// **D-279 moved the run again**, so it stands here twice. Before that rule it has the seven rises above.
/// As things stand six straddle, and the first is server 2's from term 1 to 2 again, decided 1.934 µs
/// before the isolation at 1.22321 s and traced 3.207 ms after its start.
// D-221: the first isolation's times after D-215.
// D-231: five, and the first one's times.
// PROPOSED(D-078): a follower compacts its log to its own applied index.
// D-249, D-250: seven rises, and the first of them.
// D-279: seven before it, and six as things stand.
#[test]
fn seed_1_of_the_term_raise_schedule_now_straddles_its_isolations_by_decision_time() {
    // D-279: before it, and as things stand.
    for (variants, rises, flagged) in [
        (
            before_due_ticks(Variant::Correct),
            7,
            "pre-vote: server 2 raised its term from 1 to 2 while isolated from Instant(1.23389s) to Instant(1.53389s)",
        ),
        (
            Variants::from(Variant::Correct),
            6,
            "pre-vote: server 2 raised its term from 1 to 2 while isolated from Instant(1.22321s) to Instant(1.52321s)",
        ),
    ] {
        let report = raft::run_with(
            1,
            raft::Schedule::term_raise_behind_a_step(TERM_RAISE_TRIES),
            variants,
        );
        assert_eq!(
            report.isolation_received_straddles(),
            Vec::new(),
            "seed 1 steps a message received before its isolation inside it again: it reaches \
         D-050's shape once more; re-audit the pins of seeds 1 and 4"
        );
        let straddle =
            assert_rise_straddles_the_isolation(&report, rises, (2, 1, 2, "follower"), flagged);
        assert_eq!(
            straddle.causes,
            [(1, "request-vote", 2)],
            "seed 1: the rise was not decided at the delivery of server 1's RequestVote of term \
         2, so its decision time is not that message's step: {straddle:?}"
        );
        report.check().unwrap();
    }
}

/// Seed 4 of the directed schedule pins the shape with its numbers (D-050).
/// Server 2's campaign for term 5 sent server 3 a RequestVote of term 5, delivered
/// and received at 2.853812638 s. The isolation began 7.362 µs later, at the end of
/// the watch's slice, 2.85382 s, and server 3's step took the message 12.88 µs into
/// it: a change from term 4 to 5 decided inside the window, with no message from a
/// server reaching server 3 until the heal at 3.15382 s. The check by decision time
/// flags the isolation in the words below; the check by cause excuses it, since the
/// record says the message was received before the window; and the run passes the
/// whole check. When a change to the simulator or the server moves the seed away from
/// the shape, this fails and names what it found instead.
///
/// Seed 4 held this pin until D-056's send queue moved every schedule; seed 1 held it
/// on the tree with the queue alone, and the key layout and the store's format record
/// (D-059, D-060) moved the schedules again and gave it back to seed 4: the lowest seed
/// of the schedule whose run holds exactly one such change on this tree, seed 2's
/// holding two (server 1's, from terms 3 and 5, at 2.85601 s and 3.67795 s). The shape
/// is reached on 276 of the first thousand seeds of the schedule. Seed 1's own test
/// above asserts what it reaches instead.
///
/// **Re-audited under D-078**, which moves every schedule once more. Seed 4 still holds
/// exactly one such change and keeps the pin, but it is a different one: server **2**'s
/// from term 1 to 2, caused by server 1's RequestVote of term 2, received at
/// 1.22460251 s, with the isolation beginning 7.49 µs later at 1.22461 s and the step
/// taking the message 1.017 µs into it. Seed 1 still reaches none; seed 2 now holds
/// exactly one too, so seed 4 is no longer the *lowest* such seed — the pin stays on 4
/// because it is the seed the shape has been pinned on, and seed 2's own run is not
/// pinned anywhere. The numbers below are the new ones and are asserted to the
/// nanosecond, so the next move says so.
///
/// D-215 moved the run at 1.210 s, as it did seed 1's. Seed 4 still holds exactly one such
/// change, a later one: server 2's from term 9 to 10, caused by server 1's RequestVote of
/// term 10, received at 5.562628546 s, with the isolation 1.454 µs later at 5.56263 s and the
/// step 459.194 µs into it. The shape is reached on 295 of the first thousand seeds.
///
/// D-231 moved the run off the shape: six isolations straddle by decision time, and no message
/// that was received before one is taken inside it. So the seed runs as it was before that
/// decision, with the numbers above, and is asserted to hold no such change as things stand. Seed
/// 6 holds the shape there, the lowest seed with exactly one such change: server 2's from term 1
/// to 2, caused by server 1's RequestVote of term 2, received at 1.266702598 s, with the isolation
/// 7.402 µs later and the step 2.171 ms into it. The shape is as frequent as before: 288 of the
/// first thousand seeds reach it.
///
/// D-249 and D-250 moved seeds 4 and 6 off the shape, so both stand on the runs before them,
/// and the shape is asserted on seed 35 as things stand. It is rarer than it was: 23 of seeds
/// 0..1000 have it, and 288 had it before. The rule on a hand-over does it (D-250): 289 have it
/// without that rule, and 23 with that rule alone. The schedule raises its terms by hand-overs. The
/// shape needs a third server that is busy when the vote request reaches it, and under that rule
/// the leader sends it no new write meanwhile. That reason is by reading and not measured.
///
/// **D-279 moved seed 35 off the shape**, which runs as it was before that rule. Seed 23 holds it as
/// things stand, the lowest of 29 in the first thousand: server 3's from term 6 to 7, caused by server
/// 2's RequestVote of term 7, received at 5.348090489 s, with the isolation 9.511 µs later and the step
/// 49.228 µs into it.
// D-221: the change that D-215 leaves on the seed.
// D-231: the seed as it was, and seed 6 as things stand.
// PROPOSED(D-078): a follower compacts its log to its own applied index.
// D-249, D-250: seeds 4 and 6 as they were, and seed 35 as things stand.
// D-279: seed 35 as it was, and seed 23 as things stand.
#[test]
fn seed_4_of_the_term_raise_schedule_steps_a_message_received_before_its_isolation() {
    let directed = |seed: u64, variants: Variants| {
        raft::run_with(
            seed,
            raft::Schedule::term_raise_behind_a_step(TERM_RAISE_TRIES),
            variants,
        )
    };
    let before = |seed: u64, variants: Variants| {
        run_scheduled_before_d_249(
            seed,
            raft::Schedule::term_raise_behind_a_step(TERM_RAISE_TRIES),
            variants,
        )
    };
    for seed in [4, 6] {
        let now = directed(seed, Variants::default());
        now.check().unwrap();
        assert_eq!(
            now.isolation_received_straddles(),
            Vec::new(),
            "seed {seed} steps a message received before its isolation inside it again on the \
             server as it stands: run the pin there"
        );
    }
    for (report, change, times, flagged) in [
        (
            before(4, before_d_231(Variant::Correct)),
            (2, 9, 10, 1),
            [5_562_628_546, 5_562_630_000, 5_563_089_194, 5_862_630_000],
            "pre-vote: server 2 raised its term from 9 to 10 while isolated from \
             Instant(5.56263s) to Instant(5.86263s)",
        ),
        // D-249, D-250: the lowest seed that had it before D-279.
        (
            directed(35, before_due_ticks(Variants::default())),
            (2, 8, 9, 1),
            [6_203_209_988, 6_203_210_000, 6_205_891_605, 6_503_210_000],
            "pre-vote: server 2 raised its term from 8 to 9 while isolated from \
             Instant(6.20321s) to Instant(6.50321s)",
        ),
        // D-279: the lowest seed that has it on the server as it stands.
        (
            directed(23, Variants::default()),
            (3, 6, 7, 2),
            [5_348_090_489, 5_348_100_000, 5_348_149_228, 5_648_100_000],
            "pre-vote: server 3 raised its term from 6 to 7 while isolated from \
             Instant(5.3481s) to Instant(5.6481s)",
        ),
        (
            before(6, Variants::default()),
            (2, 1, 2, 1),
            [1_266_702_598, 1_266_710_000, 1_268_880_507, 1_566_710_000],
            "pre-vote: server 2 raised its term from 1 to 2 while isolated from \
             Instant(1.26671s) to Instant(1.56671s)",
        ),
    ] {
        let seed = report.seed;
        let received = report.isolation_received_straddles();
        let [s] = received.as_slice() else {
            panic!(
                "seed {seed} no longer has exactly one term change received before an isolation \
                 and stepped inside it: {received:?}"
            );
        };
        let (server, before, term, candidate) = change;
        assert_eq!(
            (s.server, s.before, s.term, s.role, s.causes.as_slice()),
            (
                server,
                before,
                term,
                "follower",
                &[(candidate, "request-vote", term)][..]
            ),
            "seed {seed} steps another change: {s:?}"
        );
        assert_eq!(
            [s.received, s.from, s.decided, s.until],
            times.map(Instant::from_nanos),
            "seed {seed}'s receipt, isolation or step moved: {s:?}"
        );
        assert_received_straddle(&report, s);
        assert_eq!(
            report.isolation_keeps_its_term_by(RecordTime::Decided, s.server, s.from, s.until),
            Err(flagged.to_owned())
        );
        report.check().unwrap();
    }
}

/// The pair of the test above (D-050): the server without pre-vote, on the same
/// directed schedule, campaigns on its own timer while cut off, and a campaign on a
/// timer takes no peer's message, so its term change carries no receipt and the
/// check by cause must still flag it on some seed; a check that excused everything
/// would pass here. (A candidacy stepped from a granting PreVoteResponse or a
/// TimeoutNow does carry one, and is excused when that message was received by the
/// isolation's start, like any change a message caused.)
///
/// Every window the check by decision time flags whose term changes include one
/// received by the isolation's start and one that is not must be flagged by the
/// check by cause too, which is the "every" of D-050's excuse; the
/// count of such windows is printed. Each run also goes through the sweeps'
/// `checked`, so its removed catches meet D-051's assertions.
#[test]
fn a_server_without_pre_vote_is_caught_on_the_term_raise_schedule() {
    let moved = Mutex::new(MovedSeeds::default());
    let per_seed = sweep(released_seeds(), |seed| {
        let report = raft::run_with(
            seed,
            raft::Schedule::term_raise_behind_a_step(TERM_RAISE_TRIES),
            Variant::NoPreVote,
        );
        // Nothing below reads the verdict, but an undecided run is still printed (D-204).
        let _ = VariantOutcome::reported(checked(&report, &moved));
        // PROPOSED(D-050): the excuse needs every change received by the start.
        let mut mixed = 0;
        for &(server, from, until) in &report.isolations {
            let changes = report.isolation_term_changes(server, from, until);
            let before = changes
                .iter()
                .filter(|r| r.received().is_some_and(|received| received <= from))
                .count();
            // Only a window the check by decision time flags consults the excuse;
            // one the pre-vote check skips, for an install inside it, does not.
            if before > 0
                && before < changes.len()
                && report
                    .isolation_keeps_its_term_by(RecordTime::Decided, server, from, until)
                    .is_err()
            {
                mixed += 1;
                assert!(
                    report
                        .isolation_keeps_its_term_by_cause(server, from, until)
                        .is_err(),
                    "seed {seed}: server {server}'s window from {from:?} to {until:?} has a change \
                     received before it beside one that was not, and is excused: {changes:?}"
                );
            }
        }
        (report.isolation_keeps_the_term_by_cause().is_err(), mixed)
    });
    let caught = per_seed.iter().filter(|(caught, _)| *caught).count();
    let mixed: usize = per_seed.iter().map(|(_, mixed)| mixed).sum();
    eprintln!(
        "NoPreVote on the term-raise schedule: caught by the pre-vote check on {caught} of {} \
         seeds; {mixed} windows mixed a change received before the isolation with one that was \
         not, each flagged",
        released_seeds()
    );
    print_moved("NoPreVote on the term-raise schedule", moved);
    assert!(
        caught > 0,
        "NoPreVote was never caught on the term-raise schedule"
    );
}

/// Asserts that `s`, a change of an isolated server's term decided inside the
/// isolation from a message received before it, is that for the reason D-050
/// gives: the receipt at or before the isolation's start and the step inside it;
/// no message from a server delivered to the server in the window, so nothing it
/// received while cut off raised the term; a message of the new term from a server
/// delivered to it at the instant it received one, so the receipt is that
/// message's; and the check by decision time flagging the isolation while the check
/// by cause does not.
fn assert_received_straddle(report: &raft::Report, s: &raft::ReceivedStraddle) {
    let (seed, variants) = (report.seed, report.variants);
    assert!(
        s.received <= s.from && s.from < s.decided && s.decided <= s.until,
        "seed {seed} under {variants:?}: not received before and decided inside: {s:?}"
    );
    assert_eq!(
        s.deliveries, 0,
        "seed {seed} under {variants:?}: a server's message reached the isolated server in the \
         window: {s:?}"
    );
    assert!(
        s.causes
            .iter()
            .any(|&(from, _, term)| from != s.server && term == s.term),
        "seed {seed} under {variants:?}: no message of term {} was delivered at the receipt: {s:?}",
        s.term
    );
    assert!(
        report.isolations.contains(&(s.server, s.from, s.until)),
        "seed {seed} under {variants:?}: not one of the run's isolations: {s:?}"
    );
    assert!(
        report
            .isolation_keeps_its_term_by(RecordTime::Decided, s.server, s.from, s.until)
            .is_err(),
        "seed {seed} under {variants:?}: the check by decision time does not flag the \
         isolation: {s:?}"
    );
    assert_eq!(
        report.isolation_keeps_its_term_by_cause(s.server, s.from, s.until),
        Ok(()),
        "seed {seed} under {variants:?}: the check by cause flags the isolation: {s:?}"
    );
}

/// The positive control: the correct server satisfies every property on every
/// seed, and the sweep reached the states that matter.
#[test]
fn the_correct_server_passes_every_seed() {
    let coverage = Mutex::new(Coverage::default());
    let moved = Mutex::new(MovedSeeds::default());
    let per_seed = sweep(released_seeds(), |seed| {
        let report = raft::run(seed, Variant::Correct);
        tally(&coverage).add(&report);
        let result = checked(&report, &moved)
            // D-215: no server votes while a lease can count on its promise.
            .and_then(|()| lease::promises_kept(seed, &report.records, &report.schedule.drifts))
            .inspect_err(|_| write_trace(&format!("raft-{seed}"), &report.jsonl()));
        (result, report.reseed_episodes())
    });
    let coverage = coverage.into_inner().unwrap();
    eprintln!("Correct: {coverage:?}");
    few_went_on("raft", seeds(), GoesOnFor::ASlowClock, &coverage.went_on);
    // Each expected count is a sum of fractions. Preserve both the seed order
    // and the order of the episodes within it, including on parallel runners.
    let mut episodes = ReseedEpisodes::default();
    let mut lengths = EpisodeLengths::default();
    let verdicts: Vec<_> = per_seed
        .into_iter()
        .map(|(result, measurements)| {
            episodes.add(measurements, &mut lengths);
            result
        })
        .collect();
    episodes.finish(lengths);
    eprintln!("Correct: re-seed episodes (D-049): {episodes:?}");
    print_moved("Correct", moved);
    if let Err(violation) = verdict(&verdicts) {
        panic!("{violation}");
    }
    coverage.assert_complete();
}

#[path = "support/worker_counts.rs"]
mod worker_counts;

/// Compare every printed Correct record on seeds 0–19. The D-049 record includes
/// non-integral expected counts whose last bits used to depend on worker order.
#[test]
fn the_reseed_episode_record_is_identical_with_one_worker_and_four() {
    let records = |workers| {
        worker_counts::records("the_correct_server_passes_every_seed", workers, "Correct:")
    };
    let serial = records("1");
    assert_eq!(serial.len(), 3);
    for _ in 0..3 {
        assert_eq!(serial, records("4"));
    }

    // The nightly found a tied maximum outside the replay's 20 seeds. Exercise
    // both arrival orders through the same accumulator that prints its witness.
    // D-221: the seeds are here for their tie alone, which D-212 and D-215 undid. They run as
    // the nightly found them, so no later move of the schedules can undo it again.
    let first = raft::run_as_found(514, Variant::Correct);
    let second = raft::run_as_found(7124, Variant::Correct);
    assert_eq!(first.largest_follower_log().0, 342);
    assert_eq!(second.largest_follower_log().0, 342);
    for reports in [[&first, &second], [&second, &first]] {
        let mut coverage = Coverage::default();
        for report in reports {
            coverage.add(report);
        }
        assert_eq!(
            (
                coverage.largest_follower_log,
                coverage.largest_follower_log_seed
            ),
            (342, 514)
        );
    }
}

/// The negative controls: each known bug is caught on some seed, and the rate is
/// reported. Takes a set, so a pair of bugs is asked the same question as one
/// (D-045); the sweep's own list is all single variants.
fn is_caught(variants: impl Into<Variants>) {
    let variants = variants.into();
    let moved = Mutex::new(MovedSeeds::default());
    let caught: Vec<String> = sweep(released_seeds(), |seed| {
        variant_violation(checked(&raft::run(seed, variants), &moved))
    })
    .into_iter()
    .flatten()
    .collect();
    eprintln!(
        "{variants:?}: caught on {} of {} seeds, first: {}",
        caught.len(),
        released_seeds(),
        caught.first().map_or("", String::as_str)
    );
    print_moved(&format!("{variants:?}"), moved);
    assert!(!caught.is_empty(), "{variants:?} was never caught");
}

/// What reading records by decision time (D-047) moved over one sweep:
/// a line per seed whose catch it removed and per seed whose catch it added.
#[derive(Default)]
struct MovedSeeds {
    removed: Vec<(u64, String)>,
    added: Vec<(u64, String)>,
}

/// `report`'s violation, if any, with what D-047 moved on the run noted in
/// `moved`, and each removed catch asserted to have been removed for a reason the
/// entries give (issue #33), at every tier.
///
/// A removed pre-vote catch names an isolation — its server, `from` and `until` —
/// and that isolation must hold a term change of its server that straddles its
/// start: decided at or before it and traced inside it (D-047), or received at or
/// before it and decided inside it (D-050). A straddle on some other isolation of the
/// run is not the reason. A removed timer catch is the replay's first gap by
/// durability time, and [`raft::Report::timer_removal`] must give its reason, read
/// off the two replays at the gap's flag record: a reset of the server moved back
/// past it, the flag record itself moved back within the bound, or the server's
/// status there moved. Every removal has one of these, so anything else is a fault in
/// the reasoning and fails the sweep.
// PROPOSED(D-051): a removed catch is asserted against the isolation or the flag it
// names.
fn checked(report: &raft::Report, moved: &Mutex<MovedSeeds>) -> Result<(), String> {
    let (seed, variants) = (report.seed, report.variants);
    let verdict = report.check();
    match report.moved_by_decision_time(&verdict) {
        Some(Moved::Lost(was)) if was.starts_with("pre-vote: ") => {
            let Some((server, from, until)) = report.isolation_named_by(RecordTime::Durable, &was)
            else {
                panic!(
                    "seed {seed} under {variants:?}: decision time removed the catch `{was}`, but no \
                     isolation of the run is flagged in those words by durability time"
                );
            };
            let named = |s: u64, f: ananke_env::Instant, u: ananke_env::Instant| {
                (s, f, u) == (server, from, until)
            };
            let straddles: Vec<String> = report
                .isolation_term_straddles()
                .iter()
                .filter(|s| named(s.server, s.from, s.until))
                .map(|s| {
                    format!(
                        "server {} {}->{} ({}) decided {:?} before, traced {:?} after, {} in-window deliveries, at the decision {:?}",
                        s.server,
                        s.before,
                        s.term,
                        s.role,
                        s.from.duration_since(s.decided),
                        s.at.duration_since(s.from),
                        s.deliveries,
                        s.causes
                    )
                })
                // D-050: a term change received before the isolation and
                // stepped inside it is the other way the catch goes.
                .chain(
                    report
                        .isolation_received_straddles()
                        .iter()
                        .filter(|s| named(s.server, s.from, s.until))
                        .map(|s| {
                            format!(
                                "server {} {}->{} ({}) received {:?} before, decided {:?} after, {} in-window deliveries, at the receipt {:?}",
                                s.server,
                                s.before,
                                s.term,
                                s.role,
                                s.from.duration_since(s.received),
                                s.decided.duration_since(s.from),
                                s.deliveries,
                                s.causes
                            )
                        }),
                )
                .collect();
            assert!(
                !straddles.is_empty(),
                "seed {seed} under {variants:?}: decision time removed the catch `{was}`, but no \
                 term change of server {server} straddles the start of that isolation, from \
                 {from:?} to {until:?}"
            );
            tally(moved)
                .removed
                .push((seed, format!("{was} [{}]", straddles.join("; "))));
        }
        Some(Moved::Lost(was)) => {
            let gap = report
                .timer_gaps_by(TimerResets::ALL, RecordTime::Durable)
                .into_iter()
                .next();
            let Some(gap) = gap.filter(|gap| gap.violation() == was) else {
                panic!(
                    "seed {seed} under {variants:?}: decision time removed the catch `{was}`, which \
                     is not the timer replay's first gap by durability time"
                );
            };
            // PROPOSED(D-051): the reason is read off the two replays at the flag
            // record, and every removal has one.
            let reasons = report.timer_removal(&gap).unwrap_or_else(|why| {
                panic!(
                    "seed {seed} under {variants:?}: decision time removed the timer catch `{was}` \
                     for no reason the replays show: {why}"
                )
            });
            let reasons: Vec<String> = reasons
                .iter()
                .map(|reason| {
                    let (what, index) = match *reason {
                        raft::TimerRemoval::ResetMovedBack { reset } => ("reset moved back", reset),
                        raft::TimerRemoval::FlagMovedBack { flag } => ("flag moved back", flag),
                        raft::TimerRemoval::StatusMoved { record } => ("status moved", record),
                    };
                    let r = &report.records[index];
                    let event = format!("{:?}", r.event);
                    let name = event.split([' ', '{', '(']).next().unwrap_or("");
                    format!(
                        "{what}: {name} decided {:?} before the flag, traced {:?} after",
                        gap.at.duration_since(r.decided),
                        r.at.duration_since(gap.at)
                    )
                })
                .collect();
            tally(moved)
                .removed
                .push((seed, format!("{was} [{}]", reasons.join("; "))));
        }
        Some(Moved::Gained(now)) => tally(moved).added.push((seed, now)),
        None => {}
    }
    verdict
}

/// Prints what D-047 moved over a sweep, fifty lines of each at most.
fn print_moved(name: &str, moved: Mutex<MovedSeeds>) {
    let mut moved = moved.into_inner().unwrap();
    moved.removed.sort();
    moved.added.sort();
    eprintln!(
        "{name}: decision time (D-047) removed {} catches and added {}",
        moved.removed.len(),
        moved.added.len()
    );
    for (seed, line) in moved.removed.iter().take(50) {
        eprintln!("  removed: seed {seed}: {line}");
    }
    for (seed, line) in moved.added.iter().take(50) {
        eprintln!("  added: seed {seed}: {line}");
    }
}

/// The server without pre-vote campaigns on its own timer while it is cut off, so
/// its term rises are decided inside the isolation, and the pre-vote check, which
/// reads a rise by its decision time (D-047), must still see them. The
/// catches are counted by that check, not by whichever check a run failed first.
#[test]
fn a_server_without_pre_vote_is_caught() {
    let moved = Mutex::new(MovedSeeds::default());
    let caught: Vec<String> = sweep(released_seeds(), |seed| {
        variant_violation(checked(&raft::run(seed, Variant::NoPreVote), &moved))
    })
    .into_iter()
    .flatten()
    .collect();
    let by_pre_vote = caught.iter().filter(|v| v.contains(": pre-vote: ")).count();
    eprintln!(
        "{:?}: caught on {} of {} seeds, {by_pre_vote} by the pre-vote check, first: {}",
        Variants::from(Variant::NoPreVote),
        caught.len(),
        released_seeds(),
        caught.first().map_or("", String::as_str)
    );
    print_moved("NoPreVote", moved);
    assert!(
        by_pre_vote > 0,
        "NoPreVote was never caught by the pre-vote check reading decision time"
    );
}

#[test]
fn a_server_that_sends_before_it_persists_is_caught() {
    is_caught(Variant::SendBeforePersist);
}

#[test]
fn a_server_that_applies_before_commit_is_caught() {
    is_caught(Variant::ApplyBeforeCommit);
}

/// D-065's own assertion, with the known-buggy variant beside it that the same
/// fold catches (CONTRIBUTING.md's pair rule).
///
/// A follower compacts to its own applied index. On the correct system that
/// index never passes its commit index, so the prefix it drops holds nothing
/// uncommitted — and `raft::compaction_stays_committed` says so over the whole
/// trace, on every seed at every tier, as part of
/// [`the_correct_server_passes_every_seed`]'s `check()`.
///
/// `ApplyBeforeCommit` is the bug that breaks exactly that step: it hands the
/// `apply` task the entries of a persist as they become durable, before any
/// commit index reaches them (`node.rs`), so a follower's applied index runs past
/// its commit index and the record it writes names an index nothing has
/// committed. The fold is asked of that variant here on its own, rather than
/// through `check()`, because `check()` returns the first violation and state
/// machine safety usually sees this variant first: what this test measures is
/// whether the new fold *by itself* distinguishes the bug from correct code.
#[test]
fn a_server_that_applies_before_commit_compacts_past_its_commit_index() {
    let caught: Vec<String> = sweep(released_seeds(), |seed| {
        let report = raft::run(seed, Variant::ApplyBeforeCommit);
        raft::compaction_stays_committed(&report.records)
            .err()
            .map(|violation| format!("seed {seed}: {violation}"))
    })
    .into_iter()
    .flatten()
    .collect();
    eprintln!(
        "ApplyBeforeCommit: the compaction fold caught it on {} of {} seeds, first: {}",
        caught.len(),
        released_seeds(),
        caught.first().map_or("", String::as_str)
    );
    assert!(
        !caught.is_empty(),
        "the compaction fold never saw ApplyBeforeCommit compact past a commit index"
    );
}

/// The seed the follower-log bound's pair is pinned at. Three seeds of the first two thousand
/// carry a replica's log past [`raft::FOLLOWER_LOG_BOUND`] under
/// [`Variant::FollowerNeverCompacts`] — 614, 1097 and 1596 — and this is the one with the most
/// room: 890 entries against the bound's 768, where seed 1097 holds 777. A pin one per cent
/// over a bound would go quiet at the next schedule move and say nothing about it.
///
/// Seed 324 held it until D-231, with 1,025 entries. It holds 440 now.
///
/// Seed 320 held it from D-249 and D-250 to D-254. Under D-254's rule two of the first thousand
/// seeds pass the bound, 480 with 833 entries and 893 with 828.
///
/// D-282 moved seed 480, and seed 421 has the longest log of the 32 that pass the bound: 1,150 entries.
// PROPOSED(D-078): Stage B's exit measures the largest in-memory log of any
// follower replica.
// D-221: seed 324 on the server as it stands. D-231: seed 1596. D-249, D-250: seed 320. D-254: 480.
// D-282: 421.
const FOLLOWER_LOG_SEED: u64 = 421;
/// The seed that stood there until D-282, on the store before it ([`run_on_the_store_before`]).
// D-282
const FOLLOWER_LOG_SEED_BEFORE_THE_WALKS: u64 = 480;
/// The seed that stood there until D-254, on the runs before it ([`run_before_d_254`]).
const FOLLOWER_LOG_SEED_BEFORE_D_254: u64 = 320;
/// The seed that stood there until D-249 and D-250, on the runs before them.
const FOLLOWER_LOG_SEED_BEFORE_D_249: u64 = 1596;

/// The seed that held the pin before D-212 and D-219 moved its run: 878 entries as it was
/// found ([`raft::run_as_found`]), and 172 on the server as it stands, inside the bound.
// D-221
const FOLLOWER_LOG_SEED_AS_FOUND: u64 = 512;

/// A way to run a seed under one variant: [`raft::run`] or [`raft::run_as_found`].
type Run = fn(u64, Variant) -> raft::Report;

/// Stage B's exit bound on a follower's log, with the known-buggy variant beside
/// it that the same check catches (CONTRIBUTING.md's pair rule).
///
/// `FOLLOWER_NEVER_COMPACTS` is the server as it was built before D-065: a replica
/// that is not leading never compacts, so its in-memory log keeps every entry
/// since the last snapshot a leader gave it or it took itself, and grows with the
/// run. That is the only thing in the tree that can make
/// `Report::follower_log_is_bounded` fire, and before this variant existed the
/// bound was unfalsifiable — widening it from 768 entries to 49 152 changed no
/// test at any tier, which is how the review of this slice found it.
///
/// **The rate, measured before it is asserted (D-061).** Over the first two thousand
/// seeds in release, the variant is caught on **3** — 614, 1097 and 1596 — and on every
/// one of the three it is this bound that catches it. One of them is in the first thousand.
/// There were five in that thousand until D-231, and five others before D-212, D-215 and
/// D-219 but for seed 116. A tenth of a per cent to a half
/// is far too thin for a sweep at the gate's twenty seeds, so this is pinned at a
/// seed instead of swept: [`FOLLOWER_LOG_SEED`] asserts the mechanism by name, at
/// every tier, and the sweep's own `follower_log_multiples` keeps the distribution
/// in view.
///
/// The correct half of the pair is the same seed run correct: it passes, and its
/// largest follower log is inside the bound with room.
///
/// D-249 and D-250 moved seed 1596: its longest log is 240 entries now. Seed 320 took its place,
/// whose server 2 holds 876 entries against the 768, the widest margin of the five of seeds
/// 0..1000 that pass it. Before them one of the thousand did.
///
/// D-254 moved seed 320, whose longest log is 720 entries now, so it runs as it was before that
/// rule ([`run_before_d_254`]). The bound is asserted on seed 480 as things stand, whose server 3
/// holds 833 entries, the wider margin of the two of seeds 0..1000 that pass it now.
///
/// **With D-279 the shape is common.** 33 of seeds 0..1000 pass the bound as things stand, where two did,
/// and the longest log is seed 421's, of 1,150 entries. Seed 480 holds 1,087, and seed 512, which moved
/// off the bound with D-231, passes it again, with 860.
///
/// **D-282 moved seed 480**, whose longest log is 329 entries now, so it runs on the store before that entry
/// ([`run_on_the_store_before`]). 32 of seeds 0..1000 pass the bound as things stand. It is asserted on seed
/// 421, whose server 2 holds 1,150 entries, the widest margin of them. Seed 512 holds 899.
// PROPOSED(D-078): Stage B's exit measures the largest in-memory log of any
// follower replica.
// D-249, D-250: seed 320, and seed 1596 as it was. D-254: seed 480, and seed 320 as it was.
// D-279: seed 512 again.
// D-282: seed 421, and seed 480 as it was.
#[test]
fn a_replica_that_never_compacts_outgrows_the_follower_log_bound() {
    let bound = raft::FOLLOWER_LOG_BOUND;

    // D-279, D-282: 32 of seeds 0..1000 pass the bound as things stand, and seed 512 again.
    for seed in [
        FOLLOWER_LOG_SEED_BEFORE_D_249,
        FOLLOWER_LOG_SEED_BEFORE_D_254,
        FOLLOWER_LOG_SEED_BEFORE_THE_WALKS,
    ] {
        let now = raft::run(seed, Variant::FollowerNeverCompacts);
        assert_eq!(
            now.check().err(),
            None,
            "seed {seed} outgrows the bound again on the server as it stands: run the pin there"
        );
    }
    let runs: [(u64, Run); 6] = [
        (FOLLOWER_LOG_SEED, raft::run),
        (FOLLOWER_LOG_SEED_BEFORE_THE_WALKS, run_on_the_store_before),
        (FOLLOWER_LOG_SEED_AS_FOUND, raft::run),
        (FOLLOWER_LOG_SEED_BEFORE_D_254, run_before_d_254),
        (FOLLOWER_LOG_SEED_BEFORE_D_249, run_before_d_249),
        (FOLLOWER_LOG_SEED_AS_FOUND, raft::run_as_found),
    ];
    for (seed, run) in runs {
        let broken = run(seed, Variant::FollowerNeverCompacts);
        let (longest, server) = broken.largest_follower_log();
        let violation = broken.check().expect_err(&format!(
            "seed {seed} under FollowerNeverCompacts passed every check; its \
             largest follower log was {longest} entries against the {bound} of the bound"
        ));
        assert!(
            violation.contains("follower log:"),
            "seed {seed} under FollowerNeverCompacts is caught, but by something \
             else first — the pin asserts this bound's own mechanism: {violation}"
        );
        assert!(
            longest > bound,
            "the violation names the bound, so the log must be past it: {longest} of {bound} \
             on server {server}"
        );
        eprintln!(
            "FollowerNeverCompacts: seed {seed} held {longest} entries on server \
             {server}, past the bound's {bound}"
        );

        let correct = run(seed, Variant::Correct);
        let (longest, server) = correct.largest_follower_log();
        assert!(
            correct.check().is_ok(),
            "the correct half of the pair must pass: {:?}",
            correct.check().err()
        );
        assert!(
            longest <= bound,
            "the correct server's own log is what the bound is about: {longest} of {bound} \
             on server {server}"
        );
        eprintln!(
            "Correct: seed {seed} held {longest} entries on server {server}, \
             inside the {bound} of the bound"
        );
    }
}

#[test]
fn a_leader_that_commits_an_older_terms_entry_by_count_is_caught() {
    is_caught(Variant::CountOlderTermForCommit);
}

#[test]
fn a_follower_that_truncates_on_every_append_is_caught() {
    is_caught(Variant::TruncateOnEveryAppend);
}

#[test]
fn a_server_that_resets_its_timer_on_any_message_is_caught() {
    is_caught(Variant::ResetTimerOnAnyRpc);
}

/// The install that writes the staged store's `CURRENT` before the repair is
/// durable (RAFT.md §5): a crash mid-install then adopts the leader's identity, a
/// state this server never held, and state machine safety reports the restart
/// whose restated log cannot account for its recovered applied index. The
/// crash-mid-install fault aims the crash; the pair rule holds because the
/// correct server passes the same seeds above.
#[test]
fn a_server_that_installs_without_current_last_is_caught() {
    is_caught(Variant::SnapshotWithoutCurrentLast);
}

/// The adoption as built under D-038 (D-041): the old store's `CURRENT`
/// and files removed before the staged copies' directory entries are synced, a
/// staging `CURRENT` that does not parse swept as debris, and no store marker to
/// refuse the emptied directory. Its window is a crash inside the copy whose bit
/// rot lands on the staging `CURRENT` — one block, two per cent per crash — with
/// none of the copies' entries surviving, after which the server restarts on a
/// fresh store and committed-entries-stay reports the truncation from index 1.
/// The crash-mid-adoption fault aims every crash at that window and rolls the
/// rot's dice sixteen to thirty-two times on a seed that draws it.
///
/// The storm rides one seed in four (`raft::ADOPTION_STORM_IN`), which is what
/// keeps `scripts/premerge.sh` inside its quarter of an hour, and the catch rate
/// went with the share: 23 of 100 release seeds when the storm rode every
/// schedule, 8 of 100 now, and 0 of the gate's 20 — the dice are simply not
/// rolled on three seeds in four. So the catch is asserted at the hundred-seed
/// tier and the fault's firing at every tier, the shape D-044 gave
/// `RefusalNotDurable` (whose catch D-056 moved to the thousand-seed tier, its
/// rate being thinner): what a gate run must still see is that the storm was drawn
/// and that it had adoptions to crash into, so a sweep that passes is known to
/// have injected the fault. The rate is printed at every tier, and the pair rule
/// holds because the correct server passes the same seeds above.
#[test]
fn a_server_whose_adoption_is_as_built_is_caught() {
    let moved = Mutex::new(MovedSeeds::default());
    let outcomes: Vec<(Option<String>, bool, usize)> = sweep(released_seeds(), |seed| {
        let report = raft::run(seed, Variant::AdoptionAsBuilt);
        let stormed = report
            .schedule
            .faults
            .iter()
            .any(|f| matches!(f, Fault::CrashAdopting { .. }));
        let adoptions = report.count(|e| matches!(e, TraceEvent::RaftAdopted { .. }));
        (
            variant_violation(checked(&report, &moved)),
            stormed,
            adoptions,
        )
    });
    let caught: Vec<&String> = outcomes.iter().filter_map(|(v, _, _)| v.as_ref()).collect();
    let stormed = outcomes.iter().filter(|(_, s, _)| *s).count();
    let adoptions: usize = outcomes.iter().map(|(_, _, a)| *a).sum();
    eprintln!(
        "AdoptionAsBuilt: caught on {} of {} seeds, the adoption storm drawn on {stormed} seeds with {adoptions} adoptions under it, first: {}",
        caught.len(),
        released_seeds(),
        caught.first().map_or("", |v| v.as_str())
    );
    print_moved("AdoptionAsBuilt", moved);
    assert!(
        stormed > 0,
        "the adoption crash storm was drawn on no seed: the fault was not injected"
    );
    assert!(
        adoptions > 0,
        "no staged install was ever adopted: the storm had nothing to crash into"
    );
    if released_seeds() >= 100 {
        assert!(!caught.is_empty(), "AdoptionAsBuilt was never caught");
    }
}

/// The refusal that lives only in the running process, and the refused engine
/// that keeps working: the server as built before D-044. Its window is
/// a server refused for lost state whose engine then flushes the memtable the
/// recovery replayed — a manifest without the dropped table, `CURRENT` switched
/// to it and the log segments that held the lost records deleted — and a crash
/// and restart before a leader re-seeds it, after which the store is
/// self-consistent and opens clean. State machine safety reports the
/// restatement whose recovered applied index its log cannot account for, which
/// is how the thousand-seed premerge's seed 687 read.
///
/// `Fault::CrashRefused` aims at that window: the replayed memtable is over the
/// threshold only when the crash before it landed inside a flush, which is a
/// hundredth of the time unaimed, and a crash on a server already sitting
/// refused is the restart that exposes the laundered store. What every tier must
/// see is the fault firing — a crash landing on a refused server — so that a
/// sweep which passes is known to have injected it. The pair rule holds because
/// the correct server passes the same seeds above.
#[test]
fn a_server_whose_refusal_is_not_durable_is_caught() {
    let moved = Mutex::new(MovedSeeds::default());
    let outcomes: Vec<(Option<String>, usize)> = sweep(released_seeds(), |seed| {
        let report = raft::run(seed, Variant::RefusalNotDurable);
        (
            variant_violation(checked(&report, &moved)),
            crashes_while_refused(&report),
        )
    });
    let caught: Vec<&String> = outcomes.iter().filter_map(|(v, _)| v.as_ref()).collect();
    let fired = outcomes.iter().filter(|(_, hits)| *hits > 0).count();
    eprintln!(
        "RefusalNotDurable: caught on {} of {} seeds, crashed a refused server on {fired} seeds, first: {}",
        caught.len(),
        released_seeds(),
        caught.first().map_or("", |v| v.as_str())
    );
    print_moved("RefusalNotDurable", moved);
    assert!(
        fired > 0,
        "no crash ever landed on a refused server: the fault was not injected"
    );
    // The catch needs three things of one crash: it must land inside a flush, so
    // that the open after it replays two memtables; its bit rot must land in a
    // table the manifest lists, so that open is refused; and the crash after it
    // must come before a leader re-seeds the server. That is a thin conjunction —
    // on 268cf58, before D-056, 3 of the first hundred release seeds and none of the
    // gate's twenty (the first at seed 80), 14 of a thousand; at the nightly's ten
    // thousand 132 (D-047, DECISIONS.md:3141).
    //
    // D-056, the owner's decision of 2026-09-15: the catch is asserted from the
    // thousand-seed tier (the premerge and the nightly), the fault's firing at every
    // tier above, and the rate printed at every tier. On the tree with the send
    // queue alone the catch was 16 of the first thousand seeds, none of them below seed
    // 100 (the first at 119); with the key layout and the store's format record
    // (D-059, D-060) it was 9, the first at seed 158. Since D-078 moved every
    // schedule again it was 58 of the first thousand, 5.8 %, every one of the 58 the
    // `match starts` oracle's rather than state machine safety's — D-078's own entry
    // says so and D-079 re-measured it, on that branch and on `main` alike. On the tree
    // of D-113 it is **54 of the first thousand, 5.4 %**, still the first at
    // seed 20 and still every one the oracle's. The 0.7 % this comment argued from, and
    // the seven seeds it named, are the figures of the tree before D-078.
    //
    // At 5.4 % a hundred seeds catch none about once in two hundred and sixty
    // (0.946^100 = 3.9e-3) and the gate's twenty about one time in three
    // (0.946^20 = 0.33). So the hundred-seed tier is now comfortably above D-061's
    // 5 % rule rather than the coin-flip it was, and only the gate's twenty still
    // needs the pin. **Where the assertion sits is the owner's** (D-056): it stays at
    // the thousand-seed tier until the owner moves it, and this note records that the
    // reason for putting it there has gone rather than moving it. Since D-231 it is 78 of
    // the first thousand, the first at seed 0. 76 of them are the oracle's. On seeds 278 and
    // 337 commit majority catches it: the leader counts a store that was built after the
    // server's first was lost. None is state machine safety's. Seed 21's pin holds the second
    // first rise of a refused follower's match at every tier, and seed 102's holds the catch
    // by state machine safety, on seed 3905.
    if released_seeds() >= 1000 {
        assert!(!caught.is_empty(), "RefusalNotDurable was never caught");
    }
}

/// `RefusalNotDurable` tripping the match-starts fold for its own reason, at every tier: the
/// sweep above asserts the catch only from the thousand (D-056), and D-113 §5 made the
/// fold read a reset to 0 as a window where the follower holds a store. Here it does not: node 2
/// has refused its store, its answer stamped 0 is its own, and the number comes back only because
/// its refusal did not survive the crash after it, so the second rise is a store that lost its
/// state and opened again as if whole. With the trace's `RaftRefused` records taken out, the 0
/// reads as a delayed answer and the fold says nothing: the refusal is what the catch rests on.
///
/// D-215 moved the run at 1.217 s, where a read takes a round that its lease served before, and
/// D-212 and D-219 move it too: no store is refused on it now. So the seed runs as it was found
/// ([`raft::run_as_found`]), and on the server as it stands the fold is asserted quiet, for that
/// reason.
///
/// Since D-231 server 2 refuses its store on it again, twice, each time for a damaged log. No
/// recovery loses state, so the variant has nothing to forget, and the fold is quiet for that
/// reason. The shape stands on seed 0, with server 2 as well. (Seed 59 held it from D-221 to
/// D-231.) The variant is caught on 78 of seeds 0..1000, on 76 of them by this fold and because
/// the refusal is read. It was 62, on 59 of them by this fold.
///
/// D-249 and D-250 moved seed 0, and the shape is there with server 1, whose match was 365, under
/// leader 3 of term 13. The variant is caught by this fold on 74 of seeds 0..1000, and on 76
/// before.
///
/// D-254 moved seed 0, where the second rise is at another match, so the seed runs as it was
/// before that rule ([`run_before_d_254`]).
///
/// **D-279 moved seed 21 back onto the shape**, with leader 1 of term 10 and server 2's match at 371. The
/// variant is caught by this fold on 71 of seeds 0..1000 as things stand, and seed 21 is the lowest of
/// the 48 whose refusal stands as the pin asks. The run before that rule is quiet.
// D-221: seed 21 as it was found.
// D-231: seed 0 on the server as it stands.
// D-249, D-250: seed 0 with server 1. D-254: seed 0 as it was before the rule.
// D-279: seed 21 on the server as it stands.
#[test]
fn seed_21_a_refused_followers_zero_opens_no_window() {
    // D-279: as things stand.
    a_refused_followers_zero_opens_no_window(
        &raft::run(21, Variant::RefusalNotDurable),
        (1, 10),
        2,
        371,
    );
    let now = run_before_d_279(21, Variant::RefusalNotDurable);
    assert!(
        !refusals(&now).iter().any(
            |e| matches!(e, TraceEvent::RaftRefused { reason, .. } if reason.starts_with(LOST_STATE))
        ) && raft::match_starts_are_first_rises(&now.records).is_ok(),
        "seed 21 refuses a store for lost state again before D-279: run the pin there"
    );
    a_refused_followers_zero_opens_no_window(
        &raft::run_as_found(21, Variant::RefusalNotDurable),
        (1, 11),
        2,
        293,
    );
    a_refused_followers_zero_opens_no_window(
        &run_before_d_254(0, Variant::RefusalNotDurable),
        (3, 13),
        1,
        365,
    );
}

/// The shape of seed 21's pin on `report`: the leader of that term traces a second first rise of
/// `follower`'s match under incarnation 1, at `matched`.
fn a_refused_followers_zero_opens_no_window(
    report: &raft::Report,
    (leader, term): (u64, u64),
    follower: u64,
    matched: u64,
) {
    let (seed, incarnation) = (report.seed, 1);
    let records = &report.records;
    let why = raft::match_starts_are_first_rises(records)
        .err()
        .unwrap_or_else(|| panic!("seed {seed} is no longer caught by the fold: read its trace"));
    assert!(
        why.contains(&format!(
            "leader {leader} of term {term} of group 2 traced a second first rise of {follower}'s \
             match under incarnation 1"
        )),
        "the violation seed {seed} is pinned for: {why}"
    );
    let on =
        |record: &TraceRecord, node: u64| record.node.map(|at| u64::from(at.get())) == Some(node);
    let rise = |record: &TraceRecord| {
        on(record, leader)
            && matches!(record.event, TraceEvent::RaftMatchStarted { follower: f, incarnation: of, .. }
                if f == follower && of == incarnation)
    };
    let second = records
        .iter()
        .position(|record| {
            rise(record)
                && matches!(
                    record.event,
                    TraceEvent::RaftMatchStarted { matched: m, .. } if m == matched
                )
        })
        .expect("the second rise the violation names");
    let first = records[..second]
        .iter()
        .rposition(rise)
        .expect("the first rise of that key");
    let between = &records[first..second];
    let refused = between
        .iter()
        .position(|record| matches!(&record.event, TraceEvent::RaftRefused { server, .. } if *server == follower))
        .expect("the follower refused its store between the two rises");
    let zero = between[refused..]
        .iter()
        .position(|record| {
            on(record, leader)
                && matches!(record.event, TraceEvent::RaftProgressReset { follower: f, incarnation: 0, .. } if f == follower)
        })
        .expect("the leader read the follower's 0 after the refusal");
    assert!(
        between[refused + zero..].iter().any(|record| matches!(
            record.event,
            TraceEvent::RaftRecovered { server, incarnation: of, .. }
                if server == follower && of == incarnation
        )),
        "the follower did not open the same number again after the 0"
    );
    let without: Vec<TraceRecord> = records
        .iter()
        .filter(|record| !matches!(record.event, TraceEvent::RaftRefused { .. }))
        .cloned()
        .collect();
    assert_eq!(
        raft::match_starts_are_first_rises(&without),
        Ok(()),
        "with the refusal unread, the 0 reads as a delayed answer: the refusal is the catch"
    );
}

/// Seed 102, which pinned `RefusalNotDurable`'s own mechanism at every tier from
/// D-069 until D-078 moved every schedule again — a follower writes a snapshot record
/// and deletes log keys where it wrote and deleted nothing, so every simulated disk draw
/// from the first compaction on is another draw and the run after it is another run.
/// The pin was put here under the owner's decision of 2026-09-15 (D-056), in place of
/// seed 158, because the sweep asserts the catch only from the thousand-seed tier and a
/// pinned seed keeps it at the gate's twenty and CI's hundred.
///
/// **The mechanism has left this seed, and it has left the first thousand.** The search
/// CONTRIBUTING.md asks for at such a move was run over seeds 0..1000 in release on this
/// tree, for a run of `RefusalNotDurable` whose verdict is a state machine safety
/// violation *and* that crashes a refused server *and* restarts it after a lost-state
/// refusal before any install — the three facts this pin asserted: **0 of 1 000**. It
/// was 7 of 1 000 on the tree this branch is cut from (`ae75bdf`): seeds 102, 293, 378,
/// 465, 744, 893 and 926.
///
/// The variant is still caught, and more often — 58 of 1 000 against 26 — but every one
/// of the 58 is now the `match starts` oracle rather than state machine safety, where
/// before the 26 were 19 by the oracle and 7 by state machine safety. The reason is
/// D-065 itself: a follower's compaction leaves a snapshot record in the store, so the
/// laundered store that opens fresh has a prefix to account for its applied index with,
/// and the restatement no longer contradicts its own log. The oracle catches the variant
/// by the other consequence of the same bug — a store that lost its refusal opens fresh,
/// takes a new incarnation, and the leader traces a second first rise of its match.
/// **This goes to the owner**: the variant's Phase 2 standard, the catch from the
/// hundred-seed tier (§10), still holds at 5.8 %, but the mechanism D-044 names is no
/// longer reached at this tier by any seed, so no pin can keep it at the gate's twenty.
///
/// From D-078 to D-231 this test asserted the absence with its reason, so that the day an
/// open drops a table here again it says so and the pin can assert what each server does.
///
/// **That day came with D-231, and with it both halves of D-044, on server 1.** As built, the
/// open at 14.391 s drops table 12 and the store is refused for lost state at 14.402 s, in
/// the process alone. The schedule crashes the refused server three times. The refused engine
/// goes on working: it writes a manifest without table 12, and the third open says nothing of
/// that table any more. The loss is forgotten. What refuses the store there is its new table,
/// 13, which is damaged too, so nothing is caught. The correct server quiesces the engine at
/// the first loss and refuses the store at 14.528 s on the mark of that loss, whose text a crash
/// has cut short.
///
/// **The catch that this pin was made for is on seed 3905.** The first thousand have none, as
/// under D-078. A search of seeds 0..14000 for the three facts, state machine safety, a crash on
/// the refused server and a restart after the loss, found three: 3905, 5644 and 13913. On seed
/// 3905 server 1 opens the store that lost its state as if whole and recovers an applied index
/// of 316, and its log does not hold index 1. The correct server passes the seed.
///
/// D-249 and D-250 moved both seeds, so what is said above stands on the runs before them. As
/// things stand seed 102 has the pair on server 2: as built its refused store is opened again
/// and loses the same table, and the correct server refuses it on the mark, which is whole there.
/// The catch is on seed 574, whose server 2 opens the store that lost state. It is the one such
/// catch of seeds 0..1000, and there was none before.
///
/// **D-279 moved the three seeds**, which run as they were before that rule. As things stand seed 76 has the
/// pair, on server 1, and the variant opens a store that lost its state on none of seeds 0..1000.
// D-231: both halves on seed 102, and the catch by state machine safety on seed 3905.
// D-249, D-250: the pair on server 2 of seed 102, and the catch on seed 574.
// D-279: those as they were, and the pair on seed 76.
#[test]
// PROPOSED(D-078): a follower compacts its log to its own applied index.
fn seed_102_forgets_a_loss_as_built_and_seed_3905_opens_the_store_that_lost_it() {
    let lost_state = |report: &raft::Report| -> Vec<(u64, Instant)> {
        report
            .records
            .iter()
            .filter_map(|r| match &r.event {
                TraceEvent::RaftRefused { server, reason } if reason.starts_with(LOST_STATE) => {
                    Some((*server, r.at))
                }
                _ => None,
            })
            .collect()
    };
    // The refusal of server 1 that lives in the process alone, and what the schedule does to
    // it: the server goes down and starts again before an install replaces the store.
    let laundering_begins = |report: &raft::Report, of: u64| {
        let seed = report.seed;
        let lost = lost_state(report);
        let refused = lost
            .iter()
            .find(|(server, _)| *server == of)
            .map(|(_, at)| *at)
            .unwrap_or_else(|| {
                panic!(
                    "seed {seed} as built no longer refuses server {of} for lost state: {lost:?}; \
                     re-audit the pin"
                )
            });
        assert!(
            crashes_while_refused(report) > 0,
            "seed {seed} as built no longer crashes a refused server: re-audit the pin"
        );
        let restarts = report.restarts_after_lost_state_refusal();
        assert!(
            restarts
                .iter()
                .any(|&(server, from, _)| (server, from) == (of, refused)),
            "seed {seed} as built no longer restarts server {of} between its refusal for lost state \
             and an install: {restarts:?}; re-audit the pin"
        );
        refused
    };

    // D-249, D-250: as things stand the pair of seed 102 is on server 2. As built it loses table 2 at
    // two opens in a row, and the correct server refuses the second one on the mark.
    let built = run_before_d_279(102, Variant::RefusalNotDurable);
    assert_eq!(built.check().err(), None, "seed 102 as built is caught");
    laundering_begins(&built, 2);
    let correct = run_before_d_279(102, Variant::Correct);
    correct.check().unwrap();
    let mark = "the engine's recovery lost state: dropped tables [2]";
    refused_on_its_marker_after_a_loss(&correct, 2, mark);
    // The store that lost state is opened on seed 574, and not on seed 3905 any more.
    let built = run_before_d_279(574, Variant::RefusalNotDurable);
    laundering_begins(&built, 2);
    let violation = built.check().expect_err("seed 574 as built is caught");
    assert!(
        violation.starts_with(
            "seed 574: state machine safety: server 2 recovered an applied index of 161 in group \
             2 but its log does not hold index 1"
        ),
        "seed 574 as built is caught over something else: {violation}"
    );
    run_before_d_279(574, Variant::Correct).check().unwrap();
    assert_eq!(
        run_before_d_279(3905, Variant::RefusalNotDurable)
            .check()
            .err(),
        None,
        "seed 3905 as built is caught again before D-279: run the pin there"
    );
    // D-279: the pair on seed 76 as things stand, with server 1. The variant opens a store that lost
    // state on none of seeds 0..1000 there, and not on the two that had it.
    // D-282: nor as things stand. Seed 900 is caught by check 13, whose lost store gives its pre-vote.
    let built = run_on_the_store_before(76, Variant::RefusalNotDurable);
    assert_eq!(built.check().err(), None, "seed 76 as built is caught");
    laundering_begins(&built, 1);
    let correct = run_on_the_store_before(76, Variant::Correct);
    correct.check().unwrap();
    let mark = "the engine's recovery lost state: dropped tables [35]";
    refused_on_its_marker_after_a_loss(&correct, 1, mark);
    // D-282: that is on the store before this entry. As things stand the table that is lost is another.
    let built = raft::run(76, Variant::RefusalNotDurable);
    assert_eq!(built.check().err(), None, "seed 76 as built is caught");
    laundering_begins(&built, 1);
    let correct = raft::run(76, Variant::Correct);
    correct.check().unwrap();
    let mark = "the engine's recovery lost state: dropped tables [42]";
    refused_on_its_marker_after_a_loss(&correct, 1, mark);
    for seed in [574, 3905] {
        let built = raft::run(seed, Variant::RefusalNotDurable);
        assert_eq!(
            built.check().err(),
            None,
            "seed {seed} is a catch again: run the pin there"
        );
    }

    // The runs before D-249 and D-250.
    let built = run_before_d_249(102, Variant::RefusalNotDurable);
    assert_eq!(
        built.check().err(),
        None,
        "seed 102 as built is caught again: assert the catch here, as on seed 3905"
    );
    let refused = laundering_begins(&built, 1);
    let drops: Vec<(usize, u64)> = built
        .records
        .iter()
        .enumerate()
        .filter_map(|(i, r)| match r.event {
            TraceEvent::SstDropped { number, .. } => Some((i, number)),
            _ => None,
        })
        .collect();
    let numbers: Vec<u64> = drops.iter().map(|(_, number)| *number).collect();
    assert_eq!(
        numbers,
        [12, 12, 13, 13],
        "seed 102 as built: the opens no longer lose table 12 and then forget it: re-audit the pin"
    );
    assert!(
        built.records[..drops[2].0].iter().any(|r| r.at > refused
            && r.node.map(|at| u64::from(at.get())) == Some(1)
            && matches!(r.event, TraceEvent::ManifestWritten { .. })),
        "seed 102 as built: the refused engine writes no manifest before the open that has \
         forgotten table 12, so something else forgot it: re-audit the pin"
    );
    let correct = run_before_d_249(102, Variant::Correct);
    correct.check().unwrap();
    refused_on_its_marker_after_a_loss(&correct, 1, "the engine's recovery lost sta");

    // D-231: the catch, on a seed where nothing else refuses the store again.
    let built = run_before_d_249(3905, Variant::RefusalNotDurable);
    laundering_begins(&built, 1);
    let violation = built.check().expect_err("seed 3905 as built is caught");
    assert!(
        violation.starts_with(
            "seed 3905: state machine safety: server 1 recovered an applied index of 316 in group \
             2 but its log does not hold index 1"
        ),
        "seed 3905 as built is caught over something else: {violation}"
    );
    run_before_d_249(3905, Variant::Correct).check().unwrap();
}

/// Seed 158, which held the pin above from the key layout and the store's format record
/// (D-059, D-060) until D-069 moved every raft schedule that serves a read (the read is
/// served at one engine version now, an extra engine read on the path), and what it does
/// now: no engine on the run reports lost state, under either server. Nothing is dropped
/// at any open, so `RefusalNotDurable` has no refusal for a flush to launder and the
/// correct server has nothing to quiesce. The seed still refuses stores — a log that
/// stops at a bad checksum, a manifest `CURRENT` names that cannot be read, a marker
/// that cannot itself be read — but those are damage the start finds, not a recovery
/// losing writes in the middle of the state, which is the only thing either half of this
/// pair is about. A crash does still land on a refused server, so the fault fires; it
/// simply has no laundered store to expose.
///
/// The test asserts that absence with its reason, so the day an open drops a table again
/// it says so and the pin can assert what each server does with it.
///
/// **D-231 brought the correct server's half back, on server 3.** The open at 16.759 s drops
/// table 26, the engine is quiesced at 16.768 s, and the store is refused at 16.808 s on a marker
/// of which nothing can be read. It is re-seeded, and the open at 19.351 s loses table 104 and is
/// refused as well.
/// The variant's half is still not here: as built no open drops a table, and the test asserts
/// that as before. Seed 102 has both halves.
///
/// The companion for non-vacuity as built is the refusal matcher, asserted non-empty: what is
/// absent is the lost-state refusal, not every refusal, so a matcher narrowed until it finds
/// nothing fails on this seed itself.
///
/// D-249 and D-250 moved the seed, so what is said above stands on the runs before them. As
/// things stand the built server refuses the store of server 3 for a lost table, is started
/// again and finds the same loss, so it forgets nothing. The correct server loses no table.
///
/// **D-279 moved the seed**, so that stands on the run before it. As things stand the built server refuses
/// the store of server 3 for a lost table at 11.864 s and starts no more. The correct server loses a
/// table there too and re-seeds the store at 12.518 s. Its open at 16.491 s drops table 83. The node
/// crashes 1.5 ms after the engine is quiesced, before any refusal is traced, and the start after it
/// refuses the store on the mark, which names the table: the mark comes before anything else.
// D-231: the fix on server 3 of the correct server; the variant's absence as before.
// D-249, D-250: a loss as built that is found again.
// D-279: the fix on server 3 again, with the crash before the refusal.
#[test]
fn seed_158_which_pinned_the_refusal_that_is_not_durable_before_the_read_moved_loses_nothing_as_built()
 {
    let lost_state = |report: &raft::Report| -> Vec<(u64, ananke_env::Instant)> {
        report
            .records
            .iter()
            .filter_map(|r| match &r.event {
                TraceEvent::RaftRefused { server, reason } if reason.starts_with(LOST_STATE) => {
                    Some((*server, r.at))
                }
                _ => None,
            })
            .collect()
    };
    // D-249, D-250: as things stand the built server loses table 61 of server 3 at two opens in a row.
    // The second open finds the loss itself, so nothing is forgotten and the run passes. The
    // correct server loses nothing.
    // D-279: so it was before it, and that is the run here.
    let built = run_before_d_279(158, Variant::RefusalNotDurable);
    let times = [20_050_205_939, 20_133_416_119].map(Instant::from_nanos);
    assert_eq!(
        (built.check().err(), lost_state(&built)),
        (None, times.map(|at| (3, at)).to_vec()),
        "seed 158 as built is caught, or no longer finds the loss at two opens: re-audit the pin"
    );
    assert_eq!(
        built.restarts_after_lost_state_refusal(),
        [(3, times[0], Instant::from_nanos(20_077_000_000))],
        "seed 158 as built no longer starts server 3 again after its refusal for lost state"
    );
    let correct = run_before_d_279(158, Variant::Correct);
    correct.check().unwrap();
    assert!(
        !refusals(&correct).is_empty() && lost_state(&correct).is_empty(),
        "seed 158 refuses no store, or refuses one for lost state before D-279: run the pin \
         of the mark there"
    );
    // D-279: as things stand the built server finds one loss and starts no more. The correct one has
    // two. It refuses the store for the first one and re-seeds it. The second one ends in a crash that
    // comes before the refusal, and the next start refuses the store on the mark.
    let built = raft::run(158, Variant::RefusalNotDurable);
    assert_eq!(
        (built.check().err(), lost_state(&built)),
        (None, vec![(3, Instant::from_nanos(11_863_738_618))]),
        "seed 158 as built, on the server as it stands: re-audit the pin"
    );
    let correct = raft::run(158, Variant::Correct);
    correct.check().unwrap();
    let mark = "the engine's recovery lost state: dropped tables [83]";
    assert_eq!(
        lost_state(&correct),
        [(3, Instant::from_nanos(11_868_925_052))],
        "seed 158 under the correct server as it stands: re-audit the pin"
    );
    let reseeded = correct
        .records
        .iter()
        .position(|r| matches!(r.event, TraceEvent::RaftReseeded { server: 3, .. }))
        .expect("the store of the first loss is re-seeded");
    refused_on_its_marker_after_a_loss_from(&correct, 3, reseeded, mark);

    // The runs before D-249 and D-250.
    let built = run_before_d_249(158, Variant::RefusalNotDurable);
    let correct = run_before_d_249(158, Variant::Correct);
    assert_eq!(
        built.check().err(),
        None,
        "seed 158 as built is caught again: pin the mechanism rather than this absence"
    );
    assert_eq!(
        correct.check().err(),
        None,
        "seed 158 under the correct server no longer passes: re-audit the pin"
    );
    refused_on_its_marker_after_a_loss(&correct, 3, "the marker itself cannot be read");
    let report = &built;
    // The companion: the seed does refuse, so the absence below is of lost state
    // and not of the matcher finding anything at all.
    assert!(
        !refusals(report).is_empty(),
        "seed 158 under {:?} refuses no store at all, so the absence below says nothing: \
         re-audit the pin and the refusal matcher",
        report.variants
    );
    let lost = lost_state(report);
    assert!(
        lost.is_empty(),
        "seed 158 under {:?} refuses a server for lost state again ({lost:?}): the two \
         halves of D-044's pair are reachable here, so pin them",
        report.variants
    );
    assert!(
        !report.records.iter().any(|r| matches!(
            r.event,
            TraceEvent::SstDropped { .. } | TraceEvent::EngineQuiesced { .. }
        )),
        "seed 158 under {:?} drops a table or quiesces an engine again: re-audit the pin",
        report.variants
    );
}

/// Seed 119, which held the pin above from D-056's send queue until the key layout and
/// the store's format record (D-059, D-060) moved every raft schedule again, and what it
/// does now, re-audited under D-078, which moves every schedule once more — a follower
/// writes a snapshot record and deletes log keys where it wrote and deleted nothing.
///
/// The seed refuses a store again, where it refused none: server 3's start finds a
/// `RAFT-STORE` marker it cannot read and refuses on it, under the correct server and
/// under the variant alike. That is damage the *start* finds in the marker's own bytes,
/// not the lost-state refusal `RefusalNotDurable` is about: the variant's bug is what a
/// server does *after* its engine's recovery reports lost state — keep the refusal in
/// the process instead of writing it into the store — and no recovery on this run
/// reports lost state, so the variant still has nothing to do here and neither run is
/// caught. Both facts are asserted: the refusal present, no refusal for lost state, and
/// no crash landing on a refused server.
///
/// The two runs are no longer record for record the same, as they were before D-078, and
/// that is asserted as a difference rather than left unstated: a run under a variant is
/// another run once the variant changes any draw, and `Variants` is part of each core's
/// seed material. What the pin turns on is the absence of the lost-state refusal, which
/// is asserted directly on both runs, so the identity is no longer needed to carry it.
///
/// Its companion for non-vacuity is the refusal matcher, asserted non-empty on both runs
/// here, which it was not before: what is absent is the lost-state refusal, not every
/// refusal, so a matcher narrowed until it finds nothing fails on this seed itself.
///
/// D-231 took that refusal away again: on the server as it stands neither run refuses a store,
/// drops a table or quiesces an engine, which the test asserts. All of the above is asserted on the
/// two runs as they were before that decision.
// D-231: the two runs as they were, and nothing refused as things stand.
#[test]
// PROPOSED(D-078): a follower compacts its log to its own applied index.
fn seed_119_which_pinned_the_refusal_that_is_not_durable_before_the_layout_refuses_nothing() {
    for variant in [Variant::RefusalNotDurable, Variant::Correct] {
        let now = raft::run(119, variant);
        now.check().unwrap();
        assert!(
            !now.records.iter().any(|r| matches!(
                r.event,
                TraceEvent::RaftRefused { .. }
                    | TraceEvent::SstDropped { .. }
                    | TraceEvent::EngineQuiesced { .. }
            )),
            "seed 119 under {variant:?} refuses a store or loses a table again on the server as it \
             stands: re-audit the pin"
        );
    }
    let built = run_before_d_249(119, before_d_231(Variant::RefusalNotDurable));
    let correct = run_before_d_249(119, before_d_231(Variant::Correct));
    assert_eq!(
        built.check().err(),
        None,
        "seed 119 as built is caught again: re-audit the pin"
    );
    assert_eq!(
        correct.check().err(),
        None,
        "seed 119 under the correct server no longer passes: re-audit the pin"
    );
    for report in [&built, &correct] {
        // The companion: the seed does refuse, so the absence below is of lost state
        // and not of the matcher finding anything at all.
        let found = refusals(report);
        assert!(
            !found.is_empty(),
            "seed 119 under {:?} refuses no store at all, so the absence below says nothing: \
             re-audit the pin and the refusal matcher",
            report.variants
        );
        assert!(
            found.iter().all(|event| matches!(
                event,
                TraceEvent::RaftRefused { reason, .. } if !reason.starts_with(LOST_STATE)
            )),
            "seed 119 under {:?} refuses a server for lost state again ({found:?}): the variant \
             now has something to do here, so pin what it does",
            report.variants
        );
        assert!(
            !report.records.iter().any(|r| matches!(
                r.event,
                TraceEvent::SstDropped { .. } | TraceEvent::EngineQuiesced { .. }
            )),
            "seed 119 under {:?} drops a table or quiesces an engine again: a recovery here \
             lost writes, which is what the variant is about, so pin it",
            report.variants
        );
    }
    assert_eq!(
        crashes_while_refused(&built),
        0,
        "seed 119 as built: a crash lands on a refused server again; re-audit the pin"
    );
    assert_ne!(
        built.records, correct.records,
        "seed 119's two runs are record for record the same again: say so in the pin, since it \
         is a stronger statement than the one asserted here"
    );
}

/// The leader that ignores the store incarnation its followers answer with
/// (RAFT.md §3, D-042): a follower refused for lost state and re-seeded
/// from a snapshot comes back below the match index the leader recorded for it,
/// the match is monotone and the probe never reaches below it, so every answer
/// is discarded and the follower is never counted again while that leader leads.
///
/// Over 100 release seeds the sweep catches it on none, and the owner's ban on
/// `#[ignore]`d variant tests keeps the test running rather than skipped. Only
/// with the third server unavailable at the same time does the wedge stall a
/// commit, and after the last heal every fault has healed or restarted, so a
/// server is unavailable then only by refusal — and a refused server beside a
/// re-seeded one is exactly the configuration `Report::majority_up` withholds the
/// liveness bound from (D-035's carve-out). Were the bound asked there, the
/// leader as built re-seeds the refused server too, when it was designated while
/// it was down, and commits with it inside the bound. Seeing the wedge needs a
/// liveness ask when a leader in force at the last heal has a commit majority
/// among the servers that are up, quarantined ones included, and a schedule that
/// refuses a second follower under that leader, which the disk model's rot draws
/// on its own and no driver can aim. Seed 5909 was not that shape: its wedge was
/// D-043's alone (`seed_5909_which_the_nightly_found_stays_green`).
///
/// What the test asserts is what is true and what the pair rule can still be
/// held to here: the variant is really the leader as built, which the trace says
/// exactly — this leader never forgets a follower's progress, so it traces no
/// `RaftProgressReset` on any seed, while the correct server's own sweep above
/// requires one wherever it saw a refusal — and the sweep reaches the state the
/// wedge is built on, a refused follower re-seeded and applying again. A sweep
/// that could not distinguish the two leaders at all would fail here. The catch
/// rate is printed at every tier.
///
/// At the nightly's ten thousand (run 34711427220, on 14c3e17) it printed 4 of
/// 10 000, and every one was the pre-vote isolation check's trace-timing gap — a
/// term rise adopted from a message delivered before the isolation began and
/// traced after it, the gap that failed the correct server on seeds 1885 and
/// 2023 — not this bug. D-047 closes that gap: at ten thousand seeds after it
/// (runs 34731272921 and 34749071877) it printed 0 of 10 000, and the four are
/// pinned as not catches in
/// `the_nightlys_eleven_variant_catches_of_the_trace_timestamp_gap_are_not_catches`.
#[test]
fn a_leader_that_ignores_incarnations_never_forgets() {
    let moved = Mutex::new(MovedSeeds::default());
    let outcomes: Vec<(Option<String>, usize, bool)> = sweep(released_seeds(), |seed| {
        let report = raft::run(seed, Variant::IgnoreIncarnation);
        let resets = report.count(|e| matches!(e, TraceEvent::RaftProgressReset { .. }));
        let reseeded = reseed_completed(&report);
        (
            variant_violation(checked(&report, &moved)),
            resets,
            reseeded,
        )
    });
    let caught: Vec<&String> = outcomes.iter().filter_map(|(v, _, _)| v.as_ref()).collect();
    let resets: usize = outcomes.iter().map(|(_, r, _)| *r).sum();
    let reseeds = outcomes.iter().filter(|(_, _, r)| *r).count();
    eprintln!(
        "IgnoreIncarnation: caught on {} of {} seeds, {resets} progress resets, a refused follower re-seeded and applying again on {reseeds} seeds, first: {}",
        caught.len(),
        released_seeds(),
        caught.first().map_or("", |v| v.as_str())
    );
    print_moved("IgnoreIncarnation", moved);
    assert_eq!(
        resets, 0,
        "the leader that ignores incarnations reset a follower's progress: the variant was not injected"
    );
    // A refusal needs the disk's rot to land in a table still in use, and the
    // re-seed follows the refusal: twenty seeds cannot promise one, a hundred can.
    if released_seeds() >= 100 {
        assert!(
            reseeds > 0,
            "no refused follower was ever re-seeded and applying again: the sweep never reached the state the wedge is built on"
        );
    }
}

/// The leader as built before D-043: one mutable checkpoint directory per
/// index, rewritten by every take at that index under whatever stream reads it,
/// and one snapshot stream at a time, every other designated follower queued
/// behind it. A retake at the index a stream is reading scrambles that stream,
/// which never completes, and the follower queued behind it gets neither the
/// stream nor entries; with both followers uncountable the leader loses its
/// quorum and nothing commits, which the liveness check reports (nightly run
/// 34496762339, seed 5909).
///
/// `Fault::RetakeUnderStream` aims at that shape and reaches it: it fills the
/// state machine so a checkpoint is worth streaming, isolates a follower until
/// it is designated snapshot-fed, waits for the leader to open the stream, and
/// then cuts the leader's other follower off — so the leader keeps its quorum
/// through the follower it is feeding, which answers every heartbeat, and has
/// nobody to count, and its applied index stands still at the index it last
/// took, which is the index the running stream is reading. The arm rides one
/// seed in four and got as far as the stream on 16 of 100 release seeds.
///
/// It has not been shown to make the variant catchable at any tier: 0 of 100
/// release seeds, 2 of 1000 on the tree with D-056's send queue — seeds 132 and 848,
/// by the liveness check (seed 680 alone before it) — and neither catch is this arm's:
/// neither seed draws it, and their re-takes are the server's own
/// (`seed_132_which_pinned_the_combined_variant_before_the_layout_reaches_no_wedge`).
/// On the tree with the key layout (D-060) the variant is caught on **0 of the first
/// thousand**, which is D-061's open question for the owner; the arm reaches a live
/// stream on **153 of 1000** (143 before the layout, 152 before D-056) and catches
/// none of them.
///
/// Why the arm reaches the shape without catching it is worth writing down,
/// because it is not a matter of
/// running more seeds at the hundred tier. A leader needs *one* countable
/// follower for a majority, and on this sweep an install is over in about a
/// hundred and fifty milliseconds — the state machine is small and a checkpoint
/// of it is a couple of dozen chunks. The moment the fed follower's install
/// completes it is countable again, the leader commits, its applied index moves
/// off the index the stream was reading, and the freeze is over: the queue half
/// of the bug costs a second designated follower a few hundred milliseconds
/// against a two-second bound, never the bound itself. Only a stream that never
/// completes stalls a commit that long, and that needs a take to land on the
/// very directory a live stream has open — the applied index standing exactly
/// where the record already points *and* a `retake` having cleared the
/// checkpoint, a coincidence inside the snapshot task's own failure paths that
/// the arm can make likely but cannot force. The re-take at an index already
/// taken happens often on its own — 46 of 100 seeds, 525 of 1000 — and lands under a
/// live stream of that index on 180 of the thousand, on 135 of which the follower
/// never installs at that index afterwards: D-043's scrambled stream, the wedge's
/// stream half, built and stalling nothing because the leader still has a countable
/// follower. (Until D-060's re-audit of `snapshot_takes` this read "harmless every
/// time, because no stream had that directory open". The fold it read that from was
/// answering empty on every seed. What is true is that the stream half fires often and
/// wedges nothing, which the test below now asserts; the correct server is at 0 of the
/// thousand for the same measure, which is the pair.)
///
/// So the test asserts what is true: that the fault fired, on all three counts — a
/// take at an index already taken, into the directory a stream may be reading; that
/// re-take landing under a live stream the follower never installs at afterwards,
/// which is the wedge's stream half itself, from the hundred-seed tier where its
/// 13.5 % rate carries an assertion; and the aimed arm's own stream under a leader
/// that cannot commit — and that the catch holds at the tier that ever produced it,
/// the nightly's ten thousand, where the 4 liveness catches of 10 000 that the
/// assertion counts are missed about one run in fifty.
/// Asserting it at the pre-merge tier on one observation would make that tier
/// flaky; the rates are printed at every tier so the day the rate is worth an
/// assertion is visible. The pair rule holds because the correct server passes
/// the same seeds.
///
/// The nightly's ten thousand (run 34711427220) printed 13: 4 by the liveness
/// check, the wedge itself; 7 by the pre-vote isolation check's trace-timing
/// gap, the one that failed the correct server on seeds 1885 and 2023; and 2 by
/// the linearizability checker exhausting its search budget, which proves
/// nothing. The assertion used to count all thirteen. D-047 closes the
/// seven — the pre-vote check reads a rise by its decision time, and
/// `the_nightlys_eleven_variant_catches_of_the_trace_timestamp_gap_are_not_catches`
/// pins them — and a budget exhaustion is no evidence of the bug, so the
/// ten-thousand-seed assertion now counts only the liveness check's catches, which
/// are the wedge, and the catches are printed by check.
#[test]
fn a_leader_that_shares_one_snapshot_directory_and_streams_one_follower_at_a_time_is_caught() {
    let moved = Mutex::new(MovedSeeds::default());
    let outcomes: Vec<(Option<String>, bool, usize, bool, usize)> =
        sweep(released_seeds(), |seed| {
            let report = raft::run(seed, Variant::SharedSnapshotDir);
            let scrambled: Vec<_> = report
                .retakes_under_streams()
                .into_iter()
                .filter(|retake| !retake.installed_after)
                .collect();
            // D-043's own symptom under a scrambled stream: the follower answering
            // `More` for a file it has already been sent, over and over.
            let looped = scrambled
                .iter()
                .map(|retake| {
                    report.duplicate_chunk_loop(
                        retake.leader,
                        retake.range,
                        retake.follower,
                        retake.retook,
                    )
                })
                .sum();
            (
                variant_violation(checked(&report, &moved)),
                retook_at_one_index(&report),
                report.aimed_streams,
                !scrambled.is_empty(),
                looped,
            )
        });
    let caught: Vec<&String> = outcomes
        .iter()
        .filter_map(|(v, _, _, _, _)| v.as_ref())
        .collect();
    let fired = outcomes.iter().filter(|(_, fired, _, _, _)| *fired).count();
    let aimed = outcomes
        .iter()
        .filter(|(_, _, aimed, _, _)| *aimed > 0)
        .count();
    let scrambled = outcomes.iter().filter(|(_, _, _, s, _)| *s).count();
    let looped: usize = outcomes.iter().map(|(_, _, _, _, l)| l).sum();
    let liveness = caught.iter().filter(|v| v.contains(": liveness: ")).count();
    // D-047: the catches by check, the name a violation starts with.
    let mut by_check: BTreeMap<&str, usize> = BTreeMap::new();
    for violation in &caught {
        let check = violation
            .split_once(": ")
            .and_then(|(_, rest)| rest.split_once(':'))
            .map_or(violation.as_str(), |(check, _)| check);
        *by_check.entry(check).or_default() += 1;
    }
    eprintln!(
        "SharedSnapshotDir: caught on {} of {} seeds, {liveness} by the liveness check, by check {by_check:?}, re-took at an index already taken on {fired} seeds, scrambled a live stream the follower never installed after on {scrambled} seeds ({looped} duplicate-chunk loops after those), the aimed re-take arm reached its stream on {aimed} seeds, first: {}",
        caught.len(),
        released_seeds(),
        caught.first().map_or("", |v| v.as_str())
    );
    print_moved("SharedSnapshotDir", moved);
    assert!(
        fired > 0,
        "SharedSnapshotDir never re-took at an index already taken: the fault was not injected"
    );
    assert!(
        aimed > 0,
        "the aimed re-take arm never reached a stream: the shape it exists to build was never built"
    );
    // The wedge's stream half itself: a re-take into the directory a live stream
    // has open, which that follower then never installs at. On the thousand it is
    // 135 seeds (13.5 %) against the correct server's 0, so the hundred-seed tier
    // carries it and the gate's twenty do not (the owner's rule of 2026-09-15,
    // D-061). Until D-060 this was asserted nowhere, and the fold that reads it
    // was answering empty on every seed.
    if released_seeds() >= 100 {
        assert!(
            scrambled > 0,
            "SharedSnapshotDir never re-took into a directory a live stream had open and left \
             unfinished: the wedge's stream half was not built on any of the {} seeds",
            released_seeds()
        );
    }
    if released_seeds() >= 10_000 {
        assert!(
            liveness > 0,
            "SharedSnapshotDir's wedge was never caught by the liveness check; by check: {by_check:?}"
        );
    }
}

/// How many crashes landed on a server that was sitting refused for lost state:
/// what [`Fault::CrashRefused`] aims at, counted from the trace so a sweep that
/// passes is known to have injected the fault (D-044). A server is
/// refused from its `RaftRefused` until its next restatement.
fn crashes_while_refused(report: &raft::Report) -> usize {
    let mut refused: BTreeSet<u64> = BTreeSet::new();
    let mut crashes = 0;
    for event in report.events() {
        match event {
            TraceEvent::RaftRefused { server, .. } => {
                refused.insert(server);
            }
            TraceEvent::RaftRecovered { server, .. } => {
                refused.remove(&server);
            }
            TraceEvent::NodeCrashed { node } if refused.contains(&u64::from(node.get())) => {
                crashes += 1;
            }
            _ => {}
        }
    }
    crashes
}

/// Whether some server took a snapshot at the index it had already taken: the
/// re-take that, as built, sweeps and rewrites the shared directory under any
/// stream reading it (D-043). A restart re-states the record's snapshot
/// right after its `RaftTruncate`; that is the disk's picture, not a take.
fn retook_at_one_index(report: &raft::Report) -> bool {
    let mut last_take: BTreeMap<u64, u64> = BTreeMap::new();
    let mut restating: BTreeSet<u64> = BTreeSet::new();
    for event in report.events() {
        match event {
            TraceEvent::RaftTruncate { server, .. } => {
                restating.insert(server);
            }
            TraceEvent::RaftSnapshot {
                server,
                last_index,
                taken: true,
                ..
            } => {
                if !restating.remove(&server) && last_take.get(&server) == Some(&last_index) {
                    return true;
                }
                last_take.insert(server, last_index);
            }
            _ => {}
        }
    }
    false
}

/// Lease safety under drift (RAFT.md §2, invariant 6): on every seed where the
/// simulated drift exceeds the bound, either the guard revoked the drifting
/// follower's trust or the checker reports the stale read and the run fails. The
/// correct server passes every seed (above); here each exceeded seed is run with
/// the guard and without it, and the report says how many revoked, how many read
/// stale without the guard, and how many did neither. The fault's firing, a seed
/// whose drift exceeds the bound and a guard that revokes, is asserted at every
/// tier; the guardless server's stale read, `LeaseTrustsTheClock`'s catch, from the
/// thousand-seed tier (D-061).
#[test]
fn a_leader_that_trusts_the_clock_is_caught_and_the_guard_revokes() {
    /// What one seed contributes: the guardless server runs only where the drift
    /// exceeded the bound, and its stale read's violation is kept for the report.
    struct Seed {
        led: usize,
        revoked: bool,
        guardless: Option<VariantOutcome>,
        lease_reads_within: usize,
    }
    let per_seed = sweep(released_seeds(), |seed| {
        let correct = raft::run(seed, Variant::Correct);
        let led = correct.trials_led_by_slowest;
        if !correct.drift_exceeded() {
            return Seed {
                led,
                revoked: false,
                guardless: None,
                lease_reads_within: correct.lease_reads(),
            };
        }
        let revoked = correct.lease_revokes() > 0;
        let guardless = Some(VariantOutcome::reported(
            raft::run(seed, Variant::LeaseTrustsTheClock).check(),
        ));
        Seed {
            led,
            revoked,
            guardless,
            lease_reads_within: 0,
        }
    });
    let mut exceeded = 0;
    let mut revoked = 0;
    let mut stale = 0;
    let mut neither = 0;
    let mut undecided = 0;
    let mut lease_reads_within = 0;
    let mut slowest_led = 0;
    let mut first_stale = String::new();
    for seed in per_seed {
        slowest_led += seed.led;
        lease_reads_within += seed.lease_reads_within;
        let Some(guardless) = seed.guardless else {
            continue;
        };
        exceeded += 1;
        revoked += usize::from(seed.revoked);
        match guardless {
            VariantOutcome::Undecided(_) => undecided += 1,
            VariantOutcome::Violation(why)
                if why
                    .split_once(": ")
                    .is_some_and(|(_, check)| check.starts_with("linearizability: ")) =>
            {
                if first_stale.is_empty() {
                    first_stale = why;
                }
                stale += 1;
            }
            VariantOutcome::Passed | VariantOutcome::Violation(_) => {
                neither += usize::from(!seed.revoked);
            }
        }
    }
    eprintln!(
        "lease safety: drift beyond {DRIFT_BOUND_PPM} ppm on {exceeded} of {} seeds; of those, the guard revoked on {revoked}, a stale read was caught without the guard on {stale}, neither on {neither}, guardless history undecided on {undecided}; the slowest clock led {slowest_led} of the trials; {lease_reads_within} lease reads on the seeds within the bound; first stale: {first_stale}",
        released_seeds()
    );
    assert!(exceeded > 0, "no seed exceeded the drift bound");
    assert!(revoked > 0, "the guard never revoked");
    // D-061, the owner's rule of 2026-09-15: a variant caught on under 5 % of seeds
    // asserts its catch from the thousand-seed tier (the premerge and the nightly), its
    // firing at every tier above, and its rate printed at every tier. The stale read is
    // caught on 41 of the first thousand seeds on this tree, 4.1 % (40, 4.0 %, on the
    // tree D-069 left; 37, 3.7 %, before the read moved to the server it is served on;
    // 41, 4.1 %, on the tree with D-056's send queue alone, before the key layout redrew
    // them), and was on 472 of the ten thousand of the nightlies before the queue,
    // 4.72 %; the drift exceeds the bound on 503 of the thousand seeds and the guard
    // revokes on every one of them.
    //
    // The count on this tree is one lower than the same thousand seeds give with the
    // search D-080 replaced, which reported 42. The one it drops is seed 18, where the
    // old search ran out of its budget rather than proving anything: the old counter
    // read that diagnostic as a catch. D-080 decides that history, and it is linearizable, so the
    // catch was never the variant's. The rate is the honest one, and the margin below is
    // computed at 4 %, which both figures round to.
    // PROPOSED(D-080): the read-only candidates go first, together.
    // The rate that carries the assertion is over the tier's seeds, as every row of
    // D-061's table is: at 4.0 % the gate's twenty catch none with probability
    // 0.96^20 = 0.44 and a hundred with 0.96^100 = 0.017, so the assertion there would
    // fail a tree with nothing wrong the day a change redraws the schedules; a thousand
    // catch none with probability 0.96^1000 = 1.9e-18.
    if released_seeds() >= 1000 {
        assert!(stale > 0, "LeaseTrustsTheClock was never caught");
    }
}

/// What the correct server's sweep saw.
#[derive(Debug, Default)]
struct Coverage {
    /// How much longer each run went on that did, for a range that only a server with a slow
    /// clock can win (`raft::Report::went_on`), by its seed.
    // D-268
    went_on: BTreeMap<u64, Duration>,
    seeds: u64,
    uniform_seeds: u64,
    partitions: usize,
    one_way_blocks: usize,
    crashes: usize,
    leader_crashes: usize,
    stale_sender_faults: usize,
    figure_eight_faults: usize,
    burst_puts: usize,
    drift_exceeded_seeds: u64,
    lease_reads: usize,
    read_index_reads: usize,
    lease_revokes: usize,
    quorum_losses: usize,
    refusals: usize,
    duplicates: usize,
    drops: usize,
    // PROPOSED(D-056): frames a sending socket's full queue dropped. A queue of 1 024
    // fills only when one socket sends one destination faster than a gigabit drains it,
    // which no Phase 2 scenario does, so this is 0 and `assert_complete` asserts the
    // absence with that reason (D-056; CONTRIBUTING.md's rule for a state a scenario does not
    // reach). It was printed and not asserted until the mutation pass: a send queue
    // whose bound counted frames *ever sent* rather than outstanding ones turned it
    // into 3 691 drops at twenty seeds and 42 393 at a hundred with every tier green.
    queue_drops: usize,
    leaders: usize,
    terms_above_one: u64,
    truncations: usize,
    commits: usize,
    applies: usize,
    /// PROPOSED(D-069): the first rise of a leader's `matched` under a follower's
    /// store incarnation, the event SHARD.md §8's re-add window assertion reads, with
    /// the seeds that saw one: D-061 measures a counter's rate over those.
    match_starts: usize,
    seeds_with_a_match_start: u64,
    inbox_drops: usize,
    snapshots_taken: usize,
    /// Takes the fold paired with their own checkpoints
    /// ([`raft::Report::snapshot_takes`]), against `snapshots_taken`, which
    /// counts the raw records. The two are here together because the fold went
    /// silently empty once before, at D-060, and every assertion built on it
    /// passed while it did.
    takes_paired: usize,
    /// Snapshots a server really installed, and prefixes a restart re-stated:
    /// one event kind, split because D-065 made the second population large and
    /// counting them together reported installs that never happened
    /// ([`raft::Report::snapshots_installed_and_restated`]).
    // PROPOSED(D-078): a follower compacts its log to its own applied index.
    snapshots_installed: usize,
    snapshot_prefixes_restated: usize,
    snapshot_resumes: usize,
    snapshot_versions_deleted: usize,
    snapshot_takes_reused: usize,
    snapshot_streams_at_once: usize,
    compactions: usize,
    /// D-065's own path: the compactions a replica made while it was not leading,
    /// with the seeds that saw one, and the largest in-memory log any follower
    /// replica held over the sweep — Stage B's exit measurement (Q39), printed at
    /// every tier beside the bound `raft::FOLLOWER_LOG_BOUND` asserts per seed.
    // PROPOSED(D-078): a follower compacts its log to its own applied index.
    follower_compactions: usize,
    seeds_with_a_follower_compaction: u64,
    /// Of those, the ones whose prefix swallowed the configuration entry in
    /// force, so D-029's revert floor is what the replica reverts to from there.
    follower_compactions_swallowing_the_config: usize,
    largest_follower_log: u64,
    largest_follower_log_seed: u64,
    /// The distribution of the per-seed largest follower log, in multiples of
    /// `raft::SNAPSHOT_THRESHOLD`: the bound is set from the whole shape, not
    /// from the maximum alone.
    follower_log_multiples: BTreeMap<u64, u64>,
    reseeded: usize,
    reseed_completions: u64,
    progress_resets: usize,
    install_crash_faults: usize,
    adoption_crash_faults: usize,
    // D-043: the re-take-under-a-stream arm, and how many of its arms
    // got as far as the stream they aim under.
    retake_stream_faults: usize,
    aimed_streams: usize,
    adoptions: usize,
    marker_refusals: usize,
    // D-044: the crash-after-refusal fault, the crashes it landed on a
    // refused server, the engines quiesced, and the refusals the store's own
    // lost mark made.
    refusal_crash_faults: usize,
    refused_crashes: usize,
    quiesced_engines: usize,
    lost_mark_refusals: usize,
    bit_rot: usize,
    torn_writes: usize,
    // D-049: check-quorum step-downs that left a refused follower's
    // rejections uncounted for want of re-seed progress.
    step_downs_uncounting_refused: usize,
    puts: u64,
    gets: u64,
    deletes: u64,
    cas: u64,
    completed: u64,
    abandoned: u64,
    redirected: u64,
    slowest_write_after_heal: Duration,
}

/// The re-seed episodes the correct server's sweep ran (D-049,
/// `raft::Report::reseed_episodes`): the evidence D-049 records against counting
/// nothing from a refused follower. Every figure is over completed episodes, as if
/// the leader's other follower had been away for each, measured twice: up to the
/// follower's `Installed` answer, and through the adoption to its first answer
/// from the new store. An expected count sums each episode's share of window
/// placements that find a window with nothing to count; a certain count is of the
/// episodes where every placement does.
#[derive(Debug, Default)]
struct ReseedEpisodes {
    episodes: usize,
    completed: usize,
    to_installed: RuleCounts,
    /// Of the completed episodes, those whose follower answered the leader from
    /// its new store within the tenure; the rest are measured to the tenure's end.
    answered_from_store: usize,
    through_adoption: RuleCounts,
    /// No other server answering from a store for over two windows before the
    /// install: where this sweep itself left a leader's majority needing the
    /// refused follower.
    only_contact_over_two_windows: usize,
    median_length_windows: f64,
    longest_length_windows: f64,
    median_adoption_windows: f64,
    longest_adoption_windows: f64,
}

/// Expected and certain step-downs under the three ways of counting.
#[derive(Debug, Default)]
struct RuleCounts {
    expected_counting_nothing: f64,
    certain_counting_nothing: usize,
    expected_correct: f64,
    certain_correct: usize,
    expected_as_built: f64,
    certain_as_built: usize,
}

impl RuleCounts {
    fn add(&mut self, nothing: f64, correct: f64, as_built: f64) {
        self.expected_counting_nothing += nothing;
        self.certain_counting_nothing += usize::from(nothing >= 1.0);
        self.expected_correct += correct;
        self.certain_correct += usize::from(correct >= 1.0);
        self.expected_as_built += as_built;
        self.certain_as_built += usize::from(as_built >= 1.0);
    }
}

/// The completed episodes' lengths, up to the install and through the adoption.
#[derive(Default)]
struct EpisodeLengths {
    stream: Vec<f64>,
    adoption: Vec<f64>,
}

impl ReseedEpisodes {
    /// Adds one seed's episodes, and each completed one's lengths to `lengths`.
    fn add(&mut self, episodes: Vec<raft::ReseedEpisode>, lengths: &mut EpisodeLengths) {
        for episode in episodes {
            self.episodes += 1;
            if !episode.completed {
                continue;
            }
            self.completed += 1;
            lengths.stream.push(episode.length_windows);
            lengths.adoption.push(episode.adoption_windows);
            self.to_installed.add(
                episode.deposed_counting_nothing,
                episode.deposed_correct,
                episode.deposed_as_built,
            );
            self.answered_from_store += usize::from(episode.answered_from_store);
            self.through_adoption.add(
                episode.deposed_counting_nothing_through_adoption,
                episode.deposed_correct_through_adoption,
                episode.deposed_as_built_through_adoption,
            );
            self.only_contact_over_two_windows += usize::from(episode.only_contact_windows > 2.0);
        }
    }

    /// Sets the medians and the longest of the completed episodes' `lengths`.
    fn finish(&mut self, lengths: EpisodeLengths) {
        let median_and_longest = |mut all: Vec<f64>| {
            all.sort_by(f64::total_cmp);
            all.last()
                .map_or((0.0, 0.0), |&longest| (all[all.len() / 2], longest))
        };
        (self.median_length_windows, self.longest_length_windows) =
            median_and_longest(lengths.stream);
        (self.median_adoption_windows, self.longest_adoption_windows) =
            median_and_longest(lengths.adoption);
    }
}

/// Whether some refused server came back (RAFT.md §3): a `RaftRefused`, then a
/// re-seeded restatement on that server, then an apply on it.
fn reseed_completed(report: &raft::Report) -> bool {
    let mut refused: BTreeSet<u64> = BTreeSet::new();
    let mut reseeded: BTreeSet<u64> = BTreeSet::new();
    for record in &report.records {
        match &record.event {
            TraceEvent::RaftRefused { server, .. } => {
                refused.insert(*server);
            }
            TraceEvent::RaftReseeded { server, .. } if refused.contains(server) => {
                reseeded.insert(*server);
            }
            TraceEvent::RaftApply { server, .. } if reseeded.contains(server) => return true,
            _ => {}
        }
    }
    false
}

impl Coverage {
    fn add(&mut self, report: &raft::Report) {
        self.seeds += 1;
        if !report.went_on.is_zero() {
            self.went_on.insert(report.seed, report.went_on);
        }
        self.uniform_seeds += u64::from(report.uniform());
        self.partitions += report.count(|e| matches!(e, TraceEvent::PartitionStarted { .. }));
        self.one_way_blocks += report
            .schedule
            .faults
            .iter()
            .filter(|f| matches!(f, Fault::OneWay { .. }))
            .count();
        self.crashes += report.count(|e| matches!(e, TraceEvent::NodeCrashed { .. }));
        self.leader_crashes += report
            .schedule
            .faults
            .iter()
            .filter(|f| matches!(f, Fault::CrashLeader { .. }))
            .count();
        self.stale_sender_faults += report
            .schedule
            .faults
            .iter()
            .filter(|f| matches!(f, Fault::StaleSender { .. }))
            .count();
        self.figure_eight_faults += report
            .schedule
            .faults
            .iter()
            .filter(|f| matches!(f, Fault::FigureEight { .. }))
            .count();
        self.burst_puts += report.burst_puts();
        self.drift_exceeded_seeds += u64::from(report.drift_exceeded());
        self.lease_reads += report.lease_reads();
        self.read_index_reads += report.read_index_reads();
        self.lease_revokes += report.lease_revokes();
        self.quorum_losses += report.quorum_losses();
        self.refusals += report.refused.len();
        self.duplicates +=
            report.count(|e| matches!(e, TraceEvent::MessageDelivered { dup: true, .. }));
        self.drops += report.count(|e| {
            matches!(
                e,
                TraceEvent::MessageDropped {
                    reason: DropReason::Injected,
                    ..
                }
            )
        });
        self.queue_drops += report.count(|e| {
            matches!(
                e,
                TraceEvent::MessageDropped {
                    reason: DropReason::QueueFull,
                    ..
                }
            )
        });
        self.leaders += report.count(|e| matches!(e, TraceEvent::RaftLeader { .. }));
        self.terms_above_one += u64::from(
            report.has(|e| matches!(e, TraceEvent::RaftLeader { term, .. } if *term > 1)),
        );
        self.truncations += report.count(|e| matches!(e, TraceEvent::RaftTruncate { .. }));
        self.commits += report.count(|e| matches!(e, TraceEvent::RaftCommit { .. }));
        self.applies += report.count(|e| matches!(e, TraceEvent::RaftApply { .. }));
        // PROPOSED(D-069): the core already does what `RaftMatchStarted` reports;
        // this sweep is where it is seen, on every seed.
        let match_starts = report.count(|e| matches!(e, TraceEvent::RaftMatchStarted { .. }));
        self.match_starts += match_starts;
        self.seeds_with_a_match_start += u64::from(match_starts > 0);
        self.inbox_drops += report.count(|e| matches!(e, TraceEvent::RaftInboxDropped { .. }));
        self.snapshots_taken +=
            report.count(|e| matches!(e, TraceEvent::RaftSnapshot { taken: true, .. }));
        self.takes_paired += report.snapshot_takes().len();
        // PROPOSED(D-078): a follower compacts its log to its own applied index.
        let (installed, restated) = report.snapshots_installed_and_restated();
        self.snapshots_installed += installed;
        self.snapshot_prefixes_restated += restated;
        self.snapshot_resumes +=
            report.count(|e| matches!(e, TraceEvent::RaftSnapshotResumed { .. }));
        // D-043: versions swept, takes answered by the recorded
        // version, and leaders streaming to more than one follower at once.
        self.snapshot_versions_deleted +=
            report.count(|e| matches!(e, TraceEvent::RaftSnapshotDeleted { .. }));
        self.snapshot_takes_reused +=
            report.count(|e| matches!(e, TraceEvent::RaftSnapshotReused { .. }));
        self.snapshot_streams_at_once += report.count(
            |e| matches!(e, TraceEvent::RaftSnapshotStreams { streams, .. } if *streams > 1),
        );
        self.compactions += report.count(|e| matches!(e, TraceEvent::RaftCompacted { .. }));
        // PROPOSED(D-078): a follower compacts its log to its own applied index.
        let (follower_compactions, swallowed) = report.follower_compactions();
        self.follower_compactions += follower_compactions;
        self.follower_compactions_swallowing_the_config += swallowed;
        self.seeds_with_a_follower_compaction += u64::from(follower_compactions > 0);
        let (longest, _) = report.largest_follower_log();
        if longest > self.largest_follower_log
            || (longest == self.largest_follower_log
                && report.seed < self.largest_follower_log_seed)
        {
            self.largest_follower_log = longest;
            self.largest_follower_log_seed = report.seed;
        }
        *self
            .follower_log_multiples
            .entry(longest / raft::SNAPSHOT_THRESHOLD)
            .or_default() += 1;
        self.reseeded += report.count(|e| matches!(e, TraceEvent::RaftReseeded { .. }));
        self.reseed_completions += u64::from(reseed_completed(report));
        self.progress_resets += report.count(|e| matches!(e, TraceEvent::RaftProgressReset { .. }));
        self.install_crash_faults += report
            .schedule
            .faults
            .iter()
            .filter(|f| matches!(f, Fault::CrashInstalling { .. }))
            .count();
        // D-041: the crash-mid-adoption fault, the adoptions it and the
        // installs produce, and the refusals the store marker made where the
        // engine alone would have opened a fresh store.
        self.adoption_crash_faults += report
            .schedule
            .faults
            .iter()
            .filter(|f| matches!(f, Fault::CrashAdopting { .. }))
            .count();
        self.adoptions += report.count(|e| matches!(e, TraceEvent::RaftAdopted { .. }));
        // D-043: the aimed arm, and the stream it got as far as.
        self.retake_stream_faults += report
            .schedule
            .faults
            .iter()
            .filter(|f| matches!(f, Fault::RetakeUnderStream { .. }))
            .count();
        self.aimed_streams += report.aimed_streams;
        self.marker_refusals += report
            .refused
            .iter()
            .filter(|(_, reason)| reason.contains(STORE_MARKER))
            .count();
        // D-044: the crash-after-refusal arm, the crashes it landed,
        // the engines quiesced and the refusals the lost mark itself made.
        self.refusal_crash_faults += report
            .schedule
            .faults
            .iter()
            .filter(|f| matches!(f, Fault::CrashRefused { .. }))
            .count();
        self.refused_crashes += crashes_while_refused(report);
        self.quiesced_engines += report.count(|e| matches!(e, TraceEvent::EngineQuiesced { .. }));
        self.lost_mark_refusals += report
            .refused
            .iter()
            .filter(|(_, reason)| reason.contains("marker says this store lost state"))
            .count();
        self.bit_rot += report.count(|e| matches!(e, TraceEvent::BlockRotted { .. }));
        self.torn_writes += report.count(|e| matches!(e, TraceEvent::WriteTorn { .. }));
        self.step_downs_uncounting_refused += report.count(
            |e| matches!(e, TraceEvent::RaftQuorumLost { uncounted, .. } if !uncounted.is_empty()),
        );
        for op in &report.history.ops {
            match op.op {
                ClientOp::Put { .. } => self.puts += 1,
                ClientOp::Get { .. } => self.gets += 1,
                ClientOp::Delete { .. } => self.deletes += 1,
                ClientOp::Cas { .. } => self.cas += 1,
            }
        }
        self.completed += report.clients.completed;
        self.abandoned += report.clients.abandoned;
        self.redirected += report.clients.redirected;
        // The write bound is asked of every key some client wrote to after the heal
        // (SHARD.md §8), and of the slowest post-heal write to each of those keys
        // (D-076's review), so the figure is the worst of those — not the best of
        // them, and not a first completion, which is what the per-range reading is
        // for.
        for took in report.writes_after_heal_by_key().into_values().flatten() {
            self.slowest_write_after_heal = self.slowest_write_after_heal.max(took);
        }
    }

    fn assert_complete(&self) {
        for (what, seen) in [
            ("symmetric partitions", self.partitions as u64),
            ("one-way blocks", self.one_way_blocks as u64),
            ("crashes", self.crashes as u64),
            ("leader crashes", self.leader_crashes as u64),
            ("stale-sender faults", self.stale_sender_faults as u64),
            ("figure-8 drivers", self.figure_eight_faults as u64),
            ("burst puts", self.burst_puts as u64),
            (
                "seeds with drift beyond the bound",
                self.drift_exceeded_seeds,
            ),
            ("lease reads", self.lease_reads as u64),
            ("read-index reads", self.read_index_reads as u64),
            ("lease revocations", self.lease_revokes as u64),
            ("check-quorum step-downs", self.quorum_losses as u64),
            ("duplicated deliveries", self.duplicates as u64),
            ("injected drops", self.drops as u64),
            ("elections", self.leaders as u64),
            ("seeds with a term above one", self.terms_above_one),
            ("log truncations", self.truncations as u64),
            ("snapshots taken", self.snapshots_taken as u64),
            (
                "takes paired with their checkpoints",
                self.takes_paired as u64,
            ),
            ("log compactions", self.compactions as u64),
            (
                "compactions by a replica that was not leading",
                self.follower_compactions as u64,
            ),
            ("crash-mid-install faults", self.install_crash_faults as u64),
            (
                "crash-mid-adoption faults",
                self.adoption_crash_faults as u64,
            ),
            (
                "re-take-under-a-stream faults",
                self.retake_stream_faults as u64,
            ),
            ("commits", self.commits as u64),
            ("applies", self.applies as u64),
            ("bit rot", self.bit_rot as u64),
            ("puts", self.puts),
            ("gets", self.gets),
            ("deletes", self.deletes),
            ("compare-and-sets", self.cas),
            ("completed operations", self.completed),
            ("abandoned operations", self.abandoned),
            ("redirected tries", self.redirected),
            ("uniformly scheduled seeds", self.uniform_seeds),
        ] {
            assert!(seen > 0, "the sweep never saw {what}: {self:?}");
        }
        // PROPOSED(D-078): an absence with its reason. This scenario proposes one
        // configuration — the initial one, which is no log entry — and never changes
        // it, so no prefix a compaction drops can contain a configuration entry and
        // D-029's revert floor is unreachable here by construction. The measure is
        // kept in this sweep all the same, because a count above zero would mean it
        // is reading something other than what it names; where the floor *is*
        // reachable is the membership scenario, and that is where it is asserted
        // positive (`MembershipCoverage::assert_complete`).
        assert_eq!(
            self.follower_compactions_swallowing_the_config, 0,
            "the raft scenario changes no configuration, so nothing here can swallow \
             one: {self:?}"
        );
        // PROPOSED(D-069): `RaftMatchStarted` is on every seed of this sweep, not
        // merely somewhere in it: every leader's first answer from a follower raises
        // `matched` under the incarnation it carried, so the count is 1 000 of 1 000
        // seeds at the premerge and every tier below. A whole-sweep total above zero
        // is what a wrong emission rule passes; the seeds are what a rule that stops
        // emitting on a tier's worth of seeds fails. The rate is over the seeds the
        // assertion sees, as D-061 measures it: 100 %.
        assert_eq!(
            self.seeds_with_a_match_start, self.seeds,
            "a run of this sweep saw no leader's match rise under a follower's incarnation: \
             {self:?}"
        );
        // A refusal needs bit rot to land in a table or a log block still in use:
        // twenty seeds cannot promise one; a hundred can. The same goes for what
        // follows from a refusal — the re-seed — and for a resumed stream, which
        // needs a drop to land on a chunk or its acknowledgement.
        if self.seeds >= 100 {
            assert!(
                self.refusals > 0,
                "the sweep never saw a server refused for lost state: {self:?}"
            );
            assert!(
                self.torn_writes > 0,
                "the sweep never saw a torn write: {self:?}"
            );
            assert!(
                self.snapshots_installed > 0,
                "the sweep never saw a snapshot installed: {self:?}"
            );
            // PROPOSED(D-078): both halves of the split, not the sum. The split is
            // read off a record's position in the trace, and a rule that put the
            // whole population on one side would satisfy an assertion on that side
            // alone — which is how this counter, called "installed" when it held
            // both, reported installs that never happened. Asserting each half
            // says the rule divides something. (`Restating`'s own unit tests are
            // where the rule itself is held; this is the sweep's non-vacuity.)
            assert!(
                self.snapshot_prefixes_restated > 0,
                "the sweep never saw a restart re-state a compacted or installed \
                 prefix, so the install/re-statement split is putting everything \
                 on one side: {self:?}"
            );
            assert!(
                self.snapshot_resumes > 0,
                "the sweep never saw a snapshot stream resumed after loss: {self:?}"
            );
            assert!(
                self.reseeded > 0,
                "the sweep never saw a re-seeded server: {self:?}"
            );
            assert!(
                self.reseed_completions > 0,
                "no refused server was ever re-seeded and applying again: {self:?}"
            );
            // D-041: every install is adopted at the next start, so a
            // hundred seeds that install also adopt.
            assert!(
                self.adoptions > 0,
                "the sweep never saw a staged install adopted: {self:?}"
            );
            // A refused server answers from no store, and a leader that had
            // matched entries on the lost one forgets them (D-042):
            // with refusals seen, so is the reset.
            assert!(
                self.progress_resets > 0,
                "no leader ever forgot a re-seeded follower's progress: {self:?}"
            );
        }
        assert!(
            self.completed > 100 * self.seeds,
            "too few operations to mean much: {self:?}"
        );
        // PROPOSED(D-056): the send queue's drop is a state this scenario does not
        // reach, asserted as an absence with its reason rather than left printed. The
        // default queue holds 1 024 frames and drains at a gigabit, so a drop needs
        // 1 025 frames outstanding to one destination — about 1 025 frames inside the
        // 8 µs a kilobyte frame takes to write — which the raft workload cannot
        // produce: 0 at 20, 100 and 1 000 seeds here and in D-056's own measurement.
        // The deepest same-instant burst on one link measured on seed 42 is 348 frames,
        // so the margin is a factor of three, not a large one; when Stage B's batch
        // frames put many ranges on one socket this is the assertion that will say so,
        // and it becomes a bound rather than a zero.
        assert_eq!(
            self.queue_drops, 0,
            "a sending socket's queue filled and dropped a frame, which no Phase 2 \
             scenario reaches: {self:?}"
        );
    }
}

// --- The membership scenario (SPEC §3, RAFT.md §1, stage D) ---

use std::collections::BTreeMap;

use ananke_sim::membership;

/// Two membership runs with the same seed produce byte-identical traces: the
/// driver's decisions are functions of the trace and the seed alone.
#[test]
fn the_membership_scenario_has_byte_identical_traces_for_one_seed() {
    let first = membership::run(7, Variant::Correct);
    let second = membership::run(7, Variant::Correct);
    assert_eq!(first.jsonl().as_bytes(), second.jsonl().as_bytes());
}

/// The positive control: the correct server passes 3 → 5 → 3 under partition on
/// every seed, and the runs reached the states that matter. On every seed a server
/// joining the configuration is fed a snapshot while it is a learner (issue #46), which
/// the sweep asserts seed by seed, and every server it counts is one of the joiners;
/// a store refused for anything but lost state fails the run's own check. The fold's
/// other bound, the learner phase itself, is held by `membership`'s own unit test,
/// where a window can be written by hand.
#[test]
fn the_correct_server_passes_the_membership_scenario_on_every_seed() {
    let coverage = Mutex::new(MembershipCoverage::default());
    let judged = Mutex::new(IncomingJudged::default());
    let verdicts = sweep(released_seeds(), |seed| {
        let report = membership::run(seed, Variant::Correct);
        tally(&coverage).add(&report);
        report
            .checked()
            // D-216: a grow takes on servers 4 and 5, so check 13 had their logs to judge.
            .and_then(|incoming| {
                *tally(&judged) += incoming;
                if report.grow_completed && incoming.voters < 2 {
                    return Err(format!("seed {seed}: the grow completed, and {incoming}"));
                }
                Ok(())
            })
            // PROPOSED(D-058): a joining server fed by snapshot, on every seed.
            .and_then(|()| {
                let fed = report.snapshot_fed_joiners();
                if fed.is_empty() {
                    return Err(format!(
                        "seed {seed}: no server joining the configuration installed a snapshot \
                         in its learner phase"
                    ));
                }
                // And every server counted is a *joining* one. Servers 1 to 3 are the
                // initial voters and join nothing, so an install of theirs — an
                // ordinary follower catching up behind a compacted leader, which this
                // scenario produced before D-058 — is not what issue #46 asks for. The
                // emptiness check above cannot see the difference, and a fold that
                // counted every server passed every tier.
                let voters: Vec<_> = fed
                    .iter()
                    .copied()
                    .filter(|&(server, _, _)| server <= membership::INITIAL_VOTERS)
                    .collect();
                if voters.is_empty() {
                    Ok(())
                } else {
                    Err(format!(
                        "seed {seed}: {voters:?} are counted as snapshot-fed joiners, but \
                         servers 1 to {} are the initial voters and join nothing",
                        membership::INITIAL_VOTERS
                    ))
                }
            })
            // D-215
            .and_then(|()| lease::promises_kept(seed, &report.records, &report.schedule.drifts))
            .inspect_err(|_| write_trace(&format!("membership-{seed}"), &report.jsonl()))
    });
    let coverage = coverage.into_inner().unwrap();
    eprintln!("Membership: {coverage:?}");
    eprintln!("Membership: {}", judged.into_inner().unwrap());
    if let Err(violation) = verdict(&verdicts) {
        panic!("{violation}");
    }
    coverage.assert_complete(released_seeds());
}

/// The negative control: a server that counts one merged majority while joint
/// (thesis §4.3) is caught by the membership scenario's checks on some seed. How many
/// of its runs fed a joining server a snapshot is printed beside the rate.
#[test]
fn a_server_that_counts_one_majority_in_joint_consensus_is_caught() {
    let outcomes: Vec<(Option<String>, bool)> = sweep(released_seeds(), |seed| {
        let report = membership::run(seed, Variant::SingleMajorityInJointConsensus);
        (
            variant_violation(report.check()),
            !report.snapshot_fed_joiners().is_empty(),
        )
    });
    let fed = outcomes.iter().filter(|(_, fed)| *fed).count();
    let caught: Vec<String> = outcomes.into_iter().filter_map(|(v, _)| v).collect();
    eprintln!(
        "SingleMajorityInJointConsensus: caught on {} of {} seeds, a joining server fed a \
         snapshot on {fed}, first: {}",
        caught.len(),
        released_seeds(),
        caught.first().map_or("", String::as_str)
    );
    assert!(
        !caught.is_empty(),
        "SingleMajorityInJointConsensus was never caught"
    );
}

/// What the correct server's membership runs saw.
#[derive(Debug, Default)]
struct MembershipCoverage {
    seeds: u64,
    uniform_seeds: u64,
    grows_completed: u64,
    shrinks_completed: u64,
    joint_configs_taken: usize,
    new_configs_taken: usize,
    learners_promoted: usize,
    config_reverts: usize,
    elections_while_joint: usize,
    step_downs_outside_new: usize,
    partitions: usize,
    completed: u64,
    abandoned: u64,
    redirected: u64,
    worst_completion_gap: Duration,
    slowest_write_after_heal: Duration,
    // PROPOSED(D-058): snapshots installed by joining servers in their learner phase,
    // the seeds that had one, the leaders' compactions, and the seeds whose operator
    // found no compacted leader in time and the longest wait for one.
    snapshot_fed_joiners: usize,
    seeds_with_a_snapshot_fed_joiner: u64,
    // PROPOSED(D-069): the three events of SHARD.md §8 the core already does the
    // work for. This scenario is the one that drives changes, so it is where a
    // learner's round and an accepted change are seen.
    match_starts: usize,
    learner_rounds: usize,
    learner_rounds_caught_up: usize,
    changes_accepted: usize,
    seeds_with_a_match_start: u64,
    seeds_with_a_learner_round: u64,
    seeds_with_a_change_accepted: u64,
    /// The seeds whose first change did not end, also where the scheduler may starve a server.
    // D-236, D-250
    unfinished_grows: Vec<u64>,
    compactions: usize,
    seeds_with_a_compaction_fallback: u64,
    longest_compaction_wait: Duration,
    // PROPOSED(D-058): adoptions, and refusals by the reason's first clause, of which
    // only lost state may appear: a configuration key an install's repair wrote out of
    // step with its log refuses the store at the adoption's open.
    adoptions: usize,
    refusals: BTreeMap<String, usize>,
    // PROPOSED(D-058): reverts that restore a server's compacted or installed prefix's
    // configuration, and of those the ones a truncation in the running core made (the
    // core's revert floor); installs that kept a tail of the receiver's log, and those
    // whose tail carried a configuration entry (the key repair's non-trivial branch).
    reverts_to_a_prefix: usize,
    truncation_reverts_to_a_prefix: usize,
    installs_keeping_a_tail: usize,
    installs_whose_tail_carries_a_configuration: usize,
    /// D-065's own path in the scenario that has configuration entries to
    /// swallow: the compactions a replica made while not leading, and of those
    /// the ones whose prefix swallowed the configuration entry in force, so that
    /// D-029's revert floor is what the replica would revert to from there.
    ///
    /// This lives here and not only in the raft sweep because the raft scenario
    /// appends no configuration entry after the first, so its `swallowed` is
    /// **zero by construction** — a measure that can only read zero evidences
    /// nothing. The review of this slice found the corrected measure calculated
    /// nowhere that ships and asserted nowhere at all; it is asserted below, at
    /// every tier, on the rate this scenario really has.
    // PROPOSED(D-078): a follower compacts its log to its own applied index.
    follower_compactions: usize,
    follower_compactions_swallowing_the_config: usize,
    seeds_with_a_swallowed_config: u64,
}

impl MembershipCoverage {
    fn add(&mut self, report: &membership::Report) {
        self.seeds += 1;
        let joiners = report.snapshot_fed_joiners();
        self.snapshot_fed_joiners += joiners.len();
        self.seeds_with_a_snapshot_fed_joiner += u64::from(!joiners.is_empty());
        self.compactions += report.count(|e| matches!(e, TraceEvent::RaftCompacted { .. }));
        // PROPOSED(D-078): a follower compacts its log to its own applied index.
        let (follower_compactions, swallowed) = raft::follower_compactions(&report.records);
        self.follower_compactions += follower_compactions;
        self.follower_compactions_swallowing_the_config += swallowed;
        self.seeds_with_a_swallowed_config += u64::from(swallowed > 0);
        // PROPOSED(D-069): the three events emitted from this stage, each with the
        // seeds that saw one: D-061 measures a counter's rate over those.
        let match_starts = report.count(|e| matches!(e, TraceEvent::RaftMatchStarted { .. }));
        let learner_rounds = report.count(|e| matches!(e, TraceEvent::RaftLearnerRound { .. }));
        let changes = report.count(|e| matches!(e, TraceEvent::RaftChangeAccepted { .. }));
        self.match_starts += match_starts;
        self.learner_rounds += learner_rounds;
        self.changes_accepted += changes;
        self.seeds_with_a_match_start += u64::from(match_starts > 0);
        self.seeds_with_a_learner_round += u64::from(learner_rounds > 0);
        self.seeds_with_a_change_accepted += u64::from(changes > 0);
        self.learner_rounds_caught_up += report.count(|e| {
            matches!(
                e,
                TraceEvent::RaftLearnerRound {
                    caught_up: true,
                    ..
                }
            )
        });
        self.seeds_with_a_compaction_fallback += u64::from(report.compaction_fallbacks > 0);
        self.longest_compaction_wait = self.longest_compaction_wait.max(report.compaction_waited);
        self.uniform_seeds += u64::from(report.uniform());
        self.grows_completed += u64::from(report.grow_completed);
        if !report.grow_completed {
            self.unfinished_grows.push(report.seed);
        }
        self.shrinks_completed += u64::from(report.shrink_completed);
        self.partitions += report.partitions.len();
        self.completed += report.clients.completed;
        self.abandoned += report.clients.abandoned;
        self.redirected += report.clients.redirected;
        if report.uniform() {
            if let Some(gap) = report.longest_completion_gap() {
                self.worst_completion_gap = self.worst_completion_gap.max(gap);
            }
            if let Some(took) = report.time_to_write_after_heal() {
                self.slowest_write_after_heal = self.slowest_write_after_heal.max(took);
            }
        }
        // The configurations each server had in force, and who led, over the run.
        let mut in_force: BTreeMap<u64, (u64, bool)> = BTreeMap::new();
        let mut leading: BTreeSet<u64> = BTreeSet::new();
        let mut promoted: BTreeSet<(u64, u64)> = BTreeSet::new();
        // PROPOSED(D-058): per server, its compacted or installed prefix, the kind of its
        // last Raft record, and, from an adoption to its recovery, the restated
        // snapshot's index.
        let mut prefix: BTreeMap<u64, u64> = BTreeMap::new();
        let mut after_truncate: BTreeSet<u64> = BTreeSet::new();
        let mut restating: BTreeMap<u64, Option<u64>> = BTreeMap::new();
        for event in report.events() {
            let truncated = match &event {
                TraceEvent::RaftTruncate { server, .. } => Some((*server, true)),
                TraceEvent::RaftSnapshot { server, .. }
                | TraceEvent::RaftAppend { server, .. }
                | TraceEvent::RaftConfig { server, .. }
                | TraceEvent::RaftCompacted { server, .. }
                | TraceEvent::RaftAdopted { server }
                | TraceEvent::RaftRecovered { server, .. } => Some((*server, false)),
                _ => None,
            };
            let followed_truncate = truncated.is_some_and(|(s, _)| after_truncate.contains(&s));
            match truncated {
                Some((s, true)) => {
                    after_truncate.insert(s);
                }
                Some((s, false)) => {
                    after_truncate.remove(&s);
                }
                None => {}
            }
            match event {
                TraceEvent::RaftCompacted {
                    server, through, ..
                } => {
                    prefix.insert(server, through);
                }
                TraceEvent::RaftSnapshot {
                    server,
                    last_index,
                    taken: false,
                    ..
                } => {
                    if followed_truncate && let Some(slot) = restating.get_mut(&server) {
                        *slot = Some(last_index);
                    }
                    prefix.insert(server, last_index);
                }
                TraceEvent::RaftAdopted { server } => {
                    self.adoptions += 1;
                    restating.insert(server, None);
                }
                TraceEvent::RaftRecovered {
                    server,
                    applied,
                    last_index,
                    ..
                } => {
                    if restating.remove(&server).is_some() && last_index > applied {
                        self.installs_keeping_a_tail += 1;
                    }
                }
                TraceEvent::RaftRefused { reason, .. } => {
                    let clause = reason.split(':').next().unwrap_or_default().to_owned();
                    *self.refusals.entry(clause).or_default() += 1;
                }
                TraceEvent::RaftConfig {
                    server,
                    index,
                    old,
                    new,
                    joint,
                    ..
                } => {
                    if joint {
                        self.joint_configs_taken += 1;
                        for id in &new {
                            if !old.contains(id) {
                                promoted.insert((index, *id));
                            }
                        }
                    } else if index > 0 {
                        self.new_configs_taken += 1;
                        if leading.contains(&server) && !old.contains(&server) {
                            self.step_downs_outside_new += 1;
                        }
                    }
                    if let Some(&(previous, _)) = in_force.get(&server)
                        && index < previous
                    {
                        self.config_reverts += 1;
                        if index > 0 && prefix.get(&server) == Some(&index) {
                            self.reverts_to_a_prefix += 1;
                            self.truncation_reverts_to_a_prefix += usize::from(followed_truncate);
                        }
                    }
                    if let Some(Some(snapshot)) = restating.get(&server)
                        && index > *snapshot
                    {
                        self.installs_whose_tail_carries_a_configuration += 1;
                    }
                    in_force.insert(server, (index, joint));
                }
                TraceEvent::RaftTerm { server, role, .. } => {
                    if role == "leader" {
                        leading.insert(server);
                    } else {
                        leading.remove(&server);
                    }
                }
                TraceEvent::RaftLeader { server, .. } => {
                    leading.insert(server);
                    if in_force.get(&server).is_some_and(|&(_, joint)| joint) {
                        self.elections_while_joint += 1;
                    }
                }
                _ => {}
            }
        }
        self.learners_promoted += promoted.len();
    }

    fn assert_complete(&self, seeds: u64) {
        for (what, seen) in [
            ("grow completions", self.grows_completed),
            ("shrink completions", self.shrinks_completed),
            (
                "joint configurations taken",
                self.joint_configs_taken as u64,
            ),
            ("new configurations taken", self.new_configs_taken as u64),
            ("learners promoted", self.learners_promoted as u64),
            ("partitions", self.partitions as u64),
            ("completed operations", self.completed),
            ("uniformly scheduled seeds", self.uniform_seeds),
            ("log compactions", self.compactions as u64),
            // PROPOSED(D-069): a round that caught up inside the minimum election
            // timeout is the one of the four that is not on every seed — 2 494 rounds
            // over 1 000 seeds, against 5 171 rounds — so it is the one asserted as a
            // whole-sweep total. The other three are asserted per seed below.
            (
                "learner rounds that caught up",
                self.learner_rounds_caught_up as u64,
            ),
        ] {
            assert!(seen > 0, "the membership runs never saw {what}: {self:?}");
        }
        assert_eq!(
            self.seeds_with_a_snapshot_fed_joiner, seeds,
            "a membership run fed no joining server a snapshot in its learner phase: {self:?}"
        );
        // PROPOSED(D-069): SHARD.md §8's three events the core already does the work
        // for, each on *every* seed of this scenario and asserted seed by seed: the
        // driver grows the configuration on every seed, so a change is accepted and a
        // learner is tracked and caught up, and every leader's first answer from a
        // follower raises `matched` under the incarnation it carried. Measured at a
        // thousand seeds in release: 1 000 of 1 000 for each. A total above zero is
        // what an emission rule gone wrong passes — one event on one seed satisfies
        // it — and these say the rule fires where it must. The rate is over the seeds
        // the assertion sees, as D-061 measures it: 100 % for all three.
        for (what, seen) in [
            (
                "a leader's match rise under a follower's incarnation",
                self.seeds_with_a_match_start,
            ),
            (
                "a learner's catch-up round",
                self.seeds_with_a_learner_round,
            ),
            ("an accepted change", self.seeds_with_a_change_accepted),
        ] {
            assert_eq!(seen, seeds, "a membership run saw no {what}: {self:?}");
        }
        // A grow ends on every seed. The run's own check asks that only where the scheduler is
        // fair, and one that stops in the joint configuration has seen all the events above.
        // D-236 let a grow stay unfinished where the leader's log outran the joiner. No leader
        // lets it do that any more (D-250): none of 50,000 seeds has such a grow.
        assert!(
            self.unfinished_grows.is_empty(),
            "a membership run left its grow unfinished: {self:?}"
        );
        // PROPOSED(D-078): D-029's revert floor on a follower, which is what D-065
        // said this change would make routine, observed on this scenario rather than
        // argued. A follower compacts to its own applied index; when the
        // configuration entry in force sits inside the prefix that compaction drops,
        // the floor — the configuration held at the new prefix's end — is what that
        // replica reverts to. Before this change the floor was reached on 3 of 10 000
        // seeds (issue #56); here it is reached on every seed of the scenario.
        //
        // The rate, measured before it is asserted (D-061): D-078 records the sweep.
        // At 100 % of seeds the gate's twenty support it, so it is asked at every
        // tier and not merely as a sweep total — a total above zero is what a measure
        // gone structural passes, and a measure that reads the whole population is
        // exactly the failure the review of this slice found in the first build of
        // this counter.
        assert_eq!(
            self.seeds_with_a_swallowed_config, seeds,
            "a membership run saw no follower compaction swallow the configuration in \
             force, which is D-029's revert floor on a follower: {self:?}"
        );
        assert!(
            self.follower_compactions_swallowing_the_config < self.follower_compactions,
            "every follower compaction swallowed a configuration entry, which is the \
             shape of a measure that is structural rather than observed (D-039): {self:?}"
        );
        // PROPOSED(D-058): every seed adopts installs, and none is refused for anything
        // but lost state, which each run's check also fails.
        assert!(self.adoptions > 0, "no install was adopted: {self:?}");
        assert!(
            self.refusals
                .keys()
                .all(|clause| clause.starts_with(LOST_STATE)),
            "a membership run refused a store for something other than lost state: {self:?}"
        );
        // Rarer states need the partition to land inside a narrow phase of the
        // change: twenty seeds cannot promise them; a hundred can.
        if seeds >= 100 {
            for (what, seen) in [
                (
                    "step-downs of a leader outside C_new",
                    self.step_downs_outside_new as u64,
                ),
                ("configuration reverts", self.config_reverts as u64),
            ] {
                assert!(seen > 0, "the membership runs never saw {what}: {self:?}");
            }
        }
        // An election while joint needs the partition to cut a leader off inside the
        // joint phase itself. D-061, the owner's rule of 2026-09-15: a state reached on
        // under 5 % of seeds is asserted from the thousand-seed tier (the premerge and
        // the nightly) and printed with the coverage at every tier. On this tree it is
        // on 34 of the first thousand seeds, 3.4 % (34 elections, one
        // per seed; 31 seeds and the same 34 elections on the tree with D-056's send
        // queue alone, and 463 elections at the nightlies' ten thousand before the queue
        // and D-058, so at most 4.6 % of their seeds). At 3.4 % a hundred seeds see none
        // with probability 0.966^100 = 0.031 and the gate's twenty with 0.50; a thousand
        // with 0.966^1000 = 9.5e-16.
        if seeds >= 1000 {
            assert!(
                self.elections_while_joint > 0,
                "the membership runs never saw elections while joint: {self:?}"
            );
        }
        // PROPOSED(D-058): an install whose snapshot's configuration is older than the
        // receiver's, taking the receiver back to the installed prefix. The owner's
        // decision of 2026-09-15, recorded in D-058: asserted from the thousand-seed tier
        // (the premerge and the nightly) and at no lower tier, and printed with the
        // coverage at every tier. On this tree it happens on 25 of the first thousand
        // seeds, once on each, and on 3 of the first hundred — seeds 40, 94 and 95 (on
        // the tree with D-056's send queue alone it was 28 of the thousand and one of
        // the hundred, seed 97). At 2.5 % a hundred seeds see none with probability
        // 0.975^100 = 0.080 and the gate's twenty with 0.60, so the assertion there
        // would fail a tree with nothing wrong on the draw alone; a thousand see none
        // with 0.975^1000 = 1.3e-11.
        if seeds >= 1000 {
            assert!(
                self.reverts_to_a_prefix > 0,
                "the membership runs never saw reverts to a compacted or installed prefix: \
                 {self:?}"
            );
        }
    }
}

/// How many seeds the incremental checker is compared over: the hundred the owner
/// asked for at CI's tier and above, and the gate's twenty at the gate, which is a
/// twentieth more runs than the gate's raft sweeps already do (D-046).
fn compared_seeds() -> u64 {
    released_seeds().min(100)
}

/// The servers the comparison runs, one per seed in turn: the correct one, and
/// three known-buggy ones whose violations three different checks report, so that
/// the comparison sees `Err` verdicts and the words of their messages and not only
/// `Ok`.
const COMPARED: [Variant; 4] = [
    Variant::Correct,
    Variant::TruncateOnEveryAppend,
    Variant::SendBeforePersist,
    Variant::CountOlderTermForCommit,
];

/// How many prefixes of a run's trace the two are compared over, the whole trace
/// being the last of them.
const PREFIXES: usize = 8;

/// How many events are pushed into the incremental checker at a time: a prime, so
/// that no prefix the comparison looks at is a boundary the checker was fed on.
const CHUNK: usize = 37;

/// One run's comparison: at every prefix, the verdict of a checker fed the trace in
/// chunks against the verdict of the folds over that whole prefix from the first
/// record — the same `Ok` or `Err` and, when `Err`, the same words. `Ok(true)` if
/// some prefix was in violation, so the sweep can say the comparison saw one.
///
/// Both are fed the records as the sweep feeds them, each event with the node that
/// traced it ([`traced`]), so the comparison covers the checks as they are keyed by
/// group — including the two range events, which name no server of their own
/// (SHARD.md §8).
fn compare(seed: u64, variant: Variant, records: &[TraceRecord]) -> Result<bool, String> {
    let servers = raft::SERVERS as usize;
    let mut checker = Checker::new(servers);
    let mut fed = 0;
    let mut violated = false;
    for step in 1..=PREFIXES {
        let stop = records.len() * step / PREFIXES;
        while fed < stop {
            let next = (fed + CHUNK).min(stop);
            checker.extend(traced(&records[fed..next]));
            fed = next;
        }
        let incremental = checker.verdict();
        let whole = invariants::all(traced(&records[..stop]))
            .and_then(|()| invariants::commit_majority(traced(&records[..stop]), servers));
        violated |= whole.is_err();
        if incremental != whole {
            return Err(format!(
                "seed {seed}: under {variant:?}, over the first {stop} of {} records, the incremental checker said {incremental:?} and the fold over the whole prefix said {whole:?}",
                records.len()
            ));
        }
    }
    Ok(violated)
}

/// The equivalence the sweep's incremental checking rests on (issue #25,
/// D-046): a checker fed a run's records in chunks as they arrive says exactly what
/// the folds say over the whole trace from the first record — the same verdict, and
/// when it is a violation, the same message, at every prefix and on every seed. The
/// sweep stops a run at the first violation and the pinned seeds assert fragments of
/// these messages, so a checker that agreed only on `Ok` would be no checker at all;
/// a quarter of the seeds run each known-buggy server that the checks catch
/// directly, and the count of prefixes found in violation is printed so a run that
/// compared nothing but `Ok` is visible.
#[test]
fn the_incremental_checker_agrees_with_the_fold_over_the_whole_trace() {
    let compared = compared_seeds();
    let outcomes = sweep(compared, |seed| {
        let variant = COMPARED[seed as usize % COMPARED.len()];
        compare(seed, variant, &raft::run(seed, variant).records)
    });
    let violated = outcomes.iter().filter(|o| matches!(o, Ok(true))).count();
    eprintln!(
        "Incremental checker: {compared} seeds compared at {PREFIXES} prefixes each, {violated} of them with a violation to agree on"
    );
    let verdicts: Vec<Result<(), String>> = outcomes.into_iter().map(|o| o.map(|_| ())).collect();
    if let Err(mismatch) = verdict(&verdicts) {
        panic!("{mismatch}");
    }
    assert!(
        violated > 0,
        "no compared seed reached a violation: the comparison saw only Ok verdicts"
    );
}

// --- The check-quorum re-seed scenario (RAFT.md §1 and §3, D-049) ---

use ananke_sim::quorum::{self, Disk, Half};

/// One half of the re-seed scenario over the sweep's seeds under `variant`: every
/// seed's outcome and the figures the tests print.
fn quorum_sweep(variant: Variant, half: Half) -> (Vec<VariantOutcome>, QuorumFigures) {
    let figures = Mutex::new(QuorumFigures::default());
    let outcomes = sweep(released_seeds(), |seed| {
        let report = quorum::run(seed, variant, half);
        tally(&figures).add(&report);
        let result = report.check();
        if variant == Variant::Correct && result.is_err() {
            write_trace(&format!("quorum-{half:?}-{seed}"), &report.jsonl());
        }
        VariantOutcome::reported(result)
    });
    (outcomes, figures.into_inner().unwrap())
}

/// What one half of the re-seed scenario saw over a sweep, in check-quorum windows
/// of the leader's clock where it is a time.
#[derive(Debug, Default)]
struct QuorumFigures {
    seeds: u64,
    step_downs: u64,
    step_downs_naming_the_refused: u64,
    slowest_step_down_windows: f64,
    reseeded: u64,
    slowest_reseed_windows: f64,
    commits_after_install: u64,
    slowest_commit_windows: f64,
    /// The runs by how many snapshots the refused follower installed in the hold until that
    /// commit.
    // D-222
    by_installs: BTreeMap<usize, u64>,
    late_commits: quorum::LateCommits,
    chunk_acks: usize,
    refused_rejections: usize,
    oversized: usize,
}

impl QuorumFigures {
    fn add(&mut self, report: &quorum::Report) {
        self.seeds += 1;
        let (Some(cast), Some(hold), Some((cut, _))) = (report.cast, report.hold(), report.cut)
        else {
            return;
        };
        let window = report.global(cast.leader, raft::ELECTION_MIN).as_secs_f64();
        let windows = |at: ananke_env::Instant| at.duration_since(cut).as_secs_f64() / window;
        if let Some((at, uncounted)) = &hold.quorum_lost {
            self.step_downs += 1;
            self.step_downs_naming_the_refused += u64::from(uncounted.contains(&cast.refused));
            self.slowest_step_down_windows = self.slowest_step_down_windows.max(windows(*at));
        }
        if let Some(at) = hold.reseeded {
            self.reseeded += 1;
            self.slowest_reseed_windows = self.slowest_reseed_windows.max(windows(at));
        }
        if let Some(at) = hold.commit_after_install {
            self.commits_after_install += 1;
            self.slowest_commit_windows = self.slowest_commit_windows.max(windows(at));
        }
        self.late_commits.add(cut, &hold);
        *self.by_installs.entry(hold.installs.len()).or_default() += 1;
        self.chunk_acks += hold.chunk_acks;
        self.refused_rejections += hold.refused_rejections;
        self.oversized += hold.oversized;
    }
}

/// The directed scenario's positive control (D-049): on every seed, with a
/// follower refused and being re-seeded and the leader's other follower cut off,
/// the correct leader steps down within two check-quorum windows of its re-seed
/// stream being blocked, naming the refused follower as the answer it did not
/// count; and with the stream open it keeps its office through the install and
/// commits through the re-seeded follower after it. The follower needs at most
/// [`quorum::MOST_INSTALLS`] snapshots. The commit comes within
/// [`quorum::COMMIT_AFTER_INSTALL`] of the last, and in the time that so many take
/// ([`quorum::COMMIT_AFTER_CUT`], D-222).
#[test]
fn the_correct_leader_steps_down_on_a_blocked_reseed_and_commits_through_an_open_one() {
    for half in [Half::Blocked, Half::Open] {
        let (outcomes, figures) = quorum_sweep(Variant::Correct, half);
        let violations = violations(&outcomes);
        eprintln!(
            "Correct {half:?}: {} of {} seeds failed, {figures:?}, first: {}",
            violations.len(),
            released_seeds(),
            violations.first().map_or("", String::as_str)
        );
        assert!(violations.is_empty(), "{}", violations[0]);
        assert_decided(&outcomes);
        match half {
            Half::Blocked => assert_eq!(figures.step_downs_naming_the_refused, figures.seeds),
            Half::Open => {
                assert_eq!(figures.commits_after_install, figures.seeds);
                // D-222: 124 of the first 140,000 seeds, and at most 15 in each ten thousand of them.
                // A fault that makes more runs late is seen here, whatever each looks like.
                assert_eq!(figures.late_commits.check(), Ok(()));
            }
            Half::Early => unreachable!("the early cut has its own tests below"),
        }
    }
}

/// The leader as built (`RefusedCountsForQuorum`, D-049): a refused
/// follower's rejections count for check quorum whatever becomes of the re-seed
/// stream to it, so with the stream blocked and the other follower cut off the
/// leader keeps its office for the whole hold, where the correct leader above steps
/// down within two windows. The open half asks nothing of it that the correct
/// leader's does not already show, so only the blocked half runs.
#[test]
fn a_leader_that_counts_a_refused_followers_rejections_whatever_its_stream_does_is_caught() {
    let (outcomes, figures) = quorum_sweep(Variant::RefusedCountsForQuorum, Half::Blocked);
    let caught = violations(&outcomes);
    eprintln!(
        "{:?} Blocked: caught on {} of {} seeds, {figures:?}, first: {}",
        Variants::from(Variant::RefusedCountsForQuorum),
        caught.len(),
        released_seeds(),
        caught.first().map_or("", String::as_str)
    );
    assert!(
        figures.oversized > 0,
        "no chunk was lost to the limit: the block was not injected"
    );
    assert_eq!(
        caught.len() as u64,
        released_seeds(),
        "RefusedCountsForQuorum was not caught on every seed: {caught:?}"
    );
    assert!(
        caught
            .iter()
            .all(|v| v.contains(": check quorum: ") && v.contains("kept its office")),
        "caught by something other than the kept office: {caught:?}"
    );
}

/// The rejected alternative (`RefusedNeverCounts`, D-049): nothing from a
/// refused follower counts for check quorum, so with the stream open and the other
/// follower cut off the leader steps down mid-re-seed, and with the re-seeded server
/// never voting (D-035) nothing commits after the install, where the correct leader
/// above keeps its office and commits. Only the open half runs: blocked, this leader
/// steps down as the correct one does.
#[test]
fn a_leader_that_counts_nothing_from_a_refused_follower_is_caught() {
    let (outcomes, figures) = quorum_sweep(Variant::RefusedNeverCounts, Half::Open);
    let caught = violations(&outcomes);
    eprintln!(
        "{:?} Open: caught on {} of {} seeds, {figures:?}, first: {}",
        Variants::from(Variant::RefusedNeverCounts),
        caught.len(),
        released_seeds(),
        caught.first().map_or("", String::as_str)
    );
    assert_eq!(
        caught.len() as u64,
        released_seeds(),
        "RefusedNeverCounts was not caught on every seed: {caught:?}"
    );
}

/// The most seeds of the early cut, at any tier: every seed is decided the same way.
// D-212
const EARLY_CUT_CAP: u64 = 200;

/// The re-seed scenario with the third server cut off before the leader has committed the
/// refused follower's fence ([`Half::Early`]), under `variant`: each seed's outcome.
// D-212
fn early_cut(variant: Variant) -> Vec<VariantOutcome> {
    let run = seeds().min(EARLY_CUT_CAP);
    let outcomes = sweep(run, |seed| {
        let report = quorum::run(seed, variant, Half::Early);
        VariantOutcome::reported(report.check())
    });
    let caught = violations(&outcomes);
    eprintln!(
        "{:?} Early: ANANKE_SEEDS={} ran {run} (EARLY_CUT_CAP={EARLY_CUT_CAP}), {} failed, \
         first: {}",
        Variants::from(variant),
        seeds(),
        caught.len(),
        caught.first().map_or("", String::as_str)
    );
    outcomes
}

/// What the fence costs (D-212). Three servers stand one loss. Here two come together: a
/// follower has lost its store, and the third server goes before the leader has committed the
/// entry that settles the loss. On every seed the leader steps down within two check-quorum
/// windows and names the refused follower as the one it did not count, no server commits
/// anything while the third is away, and the group commits again once it is back.
// D-212
#[test]
fn a_cut_before_the_fence_is_committed_stops_the_group_until_it_heals() {
    let violations = violations(&early_cut(Variant::Correct));
    assert!(violations.is_empty(), "{}", violations[0]);
}

/// The pair: the leader before D-212 keeps its office through the same hold, on every seed,
/// and commits through the follower that lost its store. The third server it cannot hear may
/// lead a later term by then with that follower's vote; `sim/cores.rs` has the schedule.
// D-212
#[test]
fn a_leader_that_counts_a_reseeded_follower_at_once_stays_through_the_early_cut() {
    let outcomes = early_cut(Variant::ReseededCountsAtOnce);
    let caught = violations(&outcomes);
    assert_eq!(
        caught.len(),
        outcomes.len(),
        "not caught on every seed: {caught:?}"
    );
    assert!(
        caught
            .iter()
            .all(|v| v.contains(": check quorum: ") && v.contains("kept its office")),
        "caught by something other than the kept office: {caught:?}"
    );
}

/// What the scenario's instant disk leaves out (D-049), measured rather than
/// assumed: on the sweep's disk a refused server's verification, repair and
/// adoption take over a check-quorum window, it answers nothing at all meanwhile,
/// and a leader whose majority needs it steps down in that silence whichever way
/// it counts a refused follower's rejections. So the open half is asked on the
/// instant disk, and here, on the sweep's, the leader as built — which never leaves
/// a rejection uncounted, as asserted — is asserted from a hundred seeds to lose
/// office in the silence on some seed, so the day the silence is gone this test
/// says so. The correct leader's figures are printed beside it: it loses
/// office on the same kind of seed, and a step-down naming the refused follower is
/// one where the stream itself stalled for a window on the disk. A failure with no
/// step-down is a seed whose re-seed did not finish within the hold on that disk, or whose
/// commit came too late after it (D-222), printed with its seed.
///
/// A follower whose fence is not committed yet is named under either rule (D-212), so the
/// assertion is on the others. The scenario makes its cut without that commit where the third
/// server, still being fed a snapshot itself, does not give it within `FENCE_WAIT`: on two of
/// 20,000 seeds. More than `1 + seeds / 2_500` such seeds fail the test. From a thousand seeds
/// the correct leader has to name one that is behind no open fence, so the question still tells
/// the two rules apart.
// D-231, D-236: a follower behind an open fence is named under either rule.
#[test]
fn on_the_sweeps_disk_the_install_silence_deposes_the_leader_under_either_count() {
    for variant in [Variant::RefusedCountsForQuorum, Variant::Correct] {
        let outcomes = sweep(released_seeds(), |seed| {
            let report = quorum::run_on(seed, variant, Half::Open, Disk::Sweep);
            let lost = report
                .hold()
                .and_then(|hold| hold.quorum_lost)
                .map(|(_, uncounted)| uncounted);
            let past = report.uncounted_past_a_fence();
            let outcome = VariantOutcome::reported(report.check());
            ((seed, outcome, lost), past)
        });
        let (outcomes, past): (Vec<_>, Vec<_>) = outcomes.into_iter().unzip();
        let past = past.iter().filter(|named| !named.is_empty()).count();
        let failed: Vec<_> = outcomes
            .iter()
            .filter(|(_, outcome, _)| outcome.violation().is_some())
            .collect();
        let silent = failed
            .iter()
            .filter(|(_, _, l)| l.as_ref().is_some_and(Vec::is_empty))
            .count();
        let named = failed
            .iter()
            .filter(|(_, _, l)| l.as_ref().is_some_and(|u| !u.is_empty()))
            .count();
        // A failure with no step-down: the leader kept its office, and the re-seed did not
        // finish within the hold or the commit after it came too late.
        let unfinished: Vec<u64> = failed
            .iter()
            .filter(|(_, _, l)| l.is_none())
            .map(|(seed, _, _)| *seed)
            .collect();
        eprintln!(
            "{:?} Open on the sweep's disk: failed on {} of {} seeds, {silent} by a step-down with nothing uncounted, {named} by one naming the refused follower ({past} step-downs name it behind no open fence), {} with no step-down {unfinished:?}",
            Variants::from(variant),
            failed.len(),
            released_seeds(),
            unfinished.len()
        );
        if variant == Variant::RefusedCountsForQuorum {
            assert_decided(outcomes.iter().map(|(_, outcome, _)| outcome));
            assert_eq!(
                past, 0,
                "the leader as built named an uncounted follower that no open fence keeps from \
                 counting: the variant was not injected"
            );
            // D-236: and few of them stand behind one, since the scenario waits for its commit.
            assert!(
                named as u64 <= 1 + released_seeds() / 2_500,
                "the leader as built left out a follower behind an open fence on {named} seeds of \
                 {}: the fence is committed late",
                released_seeds()
            );
            if released_seeds() >= 100 {
                assert!(
                    silent > 0,
                    "the install silence deposed no leader: the instant disk may no longer be needed"
                );
            }
        } else if released_seeds() >= 1000 {
            assert!(
                past > 0,
                "the correct leader named no refused follower that is behind no open fence, so \
                 the question tells the two rules apart no more"
            );
        }
    }
}

/// What `follower` got of the snapshot streams of `leader` and what it answered, in words and in
/// the order of the trace: a chunk when it is delivered, an answer when it is sent.
// D-254
fn on_the_stream(report: &raft::Report, leader: u64, follower: u64) -> Vec<(Instant, String)> {
    let mut chunks = BTreeMap::new();
    let mut steps = Vec::new();
    for record in &report.records {
        match &record.event {
            TraceEvent::MessageSent {
                id,
                from,
                to,
                payload,
            } => {
                let ends = (raft::server_of(*from), raft::server_of(*to));
                for (_, message) in raft::messages_of(payload) {
                    match message {
                        Message::InstallSnapshot {
                            file, offset, done, ..
                        } if ends == (Some(leader), Some(follower)) => {
                            let last = if done { ", the last" } else { "" };
                            let file = String::from_utf8_lossy(&file).into_owned();
                            chunks.insert(*id, format!("{file} at {offset}{last}"));
                        }
                        Message::InstallSnapshotResponse {
                            file,
                            offset,
                            status,
                            ..
                        } if ends == (Some(follower), Some(leader)) => {
                            let file = String::from_utf8_lossy(&file).into_owned();
                            steps.push((record.at, format!("{status:?} {file} to {offset}")));
                        }
                        _ => {}
                    }
                }
            }
            TraceEvent::MessageDelivered { id, .. } => {
                steps.extend(chunks.get(id).map(|chunk| (record.at, chunk.clone())));
            }
            _ => {}
        }
    }
    steps
}

/// Seed 1268, which a ten-thousand-seed night found: a snapshot stream that no answer ends, so that
/// no client write completes after the last heal.
///
/// The checkpoint that leader 2 of term 11 streams to server 1 has a flipped bit. Server 1 refuses
/// it, and the stream starts anew. A late copy of the refused pass's last chunk ends the new pass
/// right after its first file, and the table that the leader sent meanwhile reaches a server that
/// has no stream. As built the table begins one. The first file comes behind it and is taken, and
/// server 1 answers with that file. The leader sends the table, which server 1 holds already, and
/// the answer is the same again, until the run ends.
///
/// With D-254 the same table arrives at the same server and begins nothing. Server 1 asks for the
/// stream from its start, and installs.
///
/// **D-279 moved seed 1268**, whose correct run is the one before that rule. Seed 27 stands beside it as
/// things stand, with the same steps between the same two servers: the lowest of 5 in the first thousand,
/// and of 3 since D-282.
// D-254
// D-279: the correct run as it was, and seed 27.
#[test]
fn seed_1268_a_late_chunk_begins_a_stream_that_no_answer_ends_as_built() {
    const RANGE: u64 = 2;
    const FIRST_FILE: &str = "More RAFT-FORMAT to 74";
    // From the refusal of the damaged checkpoint to the table that finds no stream.
    let both = |table: &'static str| {
        [
            "Restart  to 0",
            "RAFT-FORMAT at 0",
            "MANIFEST-000001 at 0, the last",
            FIRST_FILE,
            "Restart  to 0",
            table,
        ]
    };
    const TABLE: &str = "000014.sst at 0";
    let built = run_before_d_254(1268, Variant::Correct);
    let why = built
        .check()
        .expect_err("seed 1268 is no longer caught as built: read its stream to server 1");
    assert!(
        why.starts_with(
            "seed 1268: liveness: no client write to k0 completed after the last heal at \
             Instant(11.131s)"
        ),
        "the violation seed 1268 is pinned for: {why}"
    );
    let now = run_before_d_279(1268, Variant::Correct);
    assert_eq!(now.check(), Ok(()), "seed 1268 before D-279");
    // D-279, D-282: the lowest of 3 in the first thousand as things stand, between the same two servers.
    let another = raft::run(27, Variant::Correct);
    assert_eq!(
        another.check(),
        Ok(()),
        "seed 27 on the server as it stands"
    );

    let from_the_refusal = |report: &raft::Report| -> Vec<(Instant, String)> {
        on_the_stream(report, 2, 1)
            .into_iter()
            .skip_while(|(_, step)| !step.starts_with("Restart"))
            .collect()
    };
    let (as_built, as_it_stands) = (from_the_refusal(&built), from_the_refusal(&now));
    let of_another = from_the_refusal(&another);
    for (steps, table, then) in [
        (
            &as_built,
            TABLE,
            ["RAFT-FORMAT at 0", "More 000014.sst to 677", FIRST_FILE],
        ),
        (
            &as_it_stands,
            TABLE,
            ["Restart  to 0", "RAFT-FORMAT at 0", FIRST_FILE],
        ),
        (
            &of_another,
            "000030.sst at 0",
            ["Restart  to 0", "RAFT-FORMAT at 0", FIRST_FILE],
        ),
    ] {
        let words: Vec<&str> = steps
            .iter()
            .take(9)
            .map(|(_, step)| step.as_str())
            .collect();
        assert_eq!(words, [&both(table)[..], &then[..]].concat());
    }

    // As built, the table and that one answer are all there is from here to the end of the run.
    let rest = &as_built[9..];
    let other = rest
        .iter()
        .find(|(_, step)| step != TABLE && step != FIRST_FILE);
    assert_eq!(other, None, "the stream of seed 1268 goes on as built");
    let looped = built.duplicate_chunk_loop(2, RANGE, 1, built.last_heal);
    assert!(looped > 400, "481 times after the last heal: {looped}");
    let (last, end) = (
        rest.last().expect("the loop").0,
        built.records.last().expect("a trace").at,
    );
    assert!(
        end.as_nanos() - last.as_nanos() < 100_000_000,
        "the loop ends at {last:?} and the run at {end:?}"
    );

    // As it stands, server 1 installs a snapshot between the table and the last heal.
    // D-279: on both seeds.
    for (now, steps) in [(&now, &as_it_stands), (&another, &of_another)] {
        let table = steps[5].0;
        assert!(
            now.records.iter().any(|record| {
                record.at > table
                    && record.at < now.last_heal
                    && matches!(
                        record.event,
                        TraceEvent::RaftSnapshot {
                            server: 1,
                            taken: false,
                            ..
                        }
                    )
            }),
            "seed {}: server 1 installs nothing after the table at {table:?}",
            now.seed
        );
    }
}
