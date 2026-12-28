//! The node's snapshot wiring: a stream flows and an install completes, per range and
//! per follower (SHARD.md §12, Stage B's "installs on the node"; §11, storage 5).
//!
//! `ananke_shard::snapshot` has existed since PR #83 and `ananke_shard::server::run`
//! never ran it (PR #86). This binary is the directed evidence that it does now: eight
//! streams and eight installs on every seed, and each of the mutations below seen to
//! fail the check the correct node passes (CONTRIBUTING.md's pair rule).
//!
//! The scenario is `ananke_sim::install`: five voters, four ranges, three nodes
//! running while two are absent, and the two joining after the running three have
//! compacted past them.

use ananke_raft::core::Variants;
use ananke_shard::invariants::{self, Judged};
use ananke_shard::variant::{NodeVariant, NodeVariants};
use ananke_sim::install::{self, Report};
use ananke_sim::{seeds, sweep, tally, verdict};

/// The correct node.
fn correct(seed: u64) -> Report {
    install::run(seed, Variants::default(), NodeVariants::correct())
}

/// The correct node's cores, with one of the wiring's variants on the node itself.
fn with(seed: u64, variant: NodeVariant) -> Report {
    install::run(
        seed,
        Variants::default(),
        NodeVariants::correct().with(variant),
    )
}

#[test]
fn a_stream_flows_and_an_install_completes_on_every_range_and_every_follower() {
    let report = correct(1);
    report
        .check()
        .expect("the correct node installs on every range and every follower");

    // The figures the claim rests on, printed rather than asserted in the abstract:
    // eight (range, follower) streams, eight installs, eight creations.
    let owed = Report::owed();
    println!(
        "install: {} streams opened, {} installs completed, {} replicas created by \
         their install, {} states read back, {} writes committed before the late nodes \
         joined, {} streams at once on one leader; {} owed",
        report.streams().len(),
        report.installs().len(),
        report.created_by_install().len(),
        report.states().len(),
        report.wrote,
        report.streams_at_once(),
        owed.len()
    );
    assert!(
        report.installs().len() >= owed.len(),
        "the run installed on fewer (server, range) pairs than it owed"
    );
    // The client made progress at all: without this the whole run could have elected,
    // idled, taken nothing and installed nothing, and every clause above would be
    // vacuous. It is an observation, not a tuned figure — seed 1 committed well over a
    // thousand writes — so what is asserted is that it is not zero.
    assert!(
        report.wrote > 0,
        "the client committed nothing before the late nodes joined, so every range's \
         log was empty and nothing above is evidence of anything"
    );

    // The refusals, by reason: what RAFT.md:209-212's bounds count and what they must
    // not (D-090). Printed rather than asserted — the figure is evidence about this
    // tree, and the bounds themselves are checked where they are decided, in
    // `ananke_shard::install`.
    // PROPOSED(D-090): the restart and cap-wait counts are readable from a run.
    println!("install: start-overs by reason: {:?}", report.start_overs());
}

/// How many seeds this binary runs, at every tier.
///
/// It does **not** read `ANANKE_SEEDS`, and that is deliberate rather than an
/// oversight. This is a directed scenario: its situation — four ranges compacted past
/// two absent voters — is reached by construction on every seed, not searched for
/// among rare interleavings, and `Report::reached` fails any seed that does not reach
/// it. What varies between seeds here is the network's losses and the scheduler's
/// order, which is worth a handful of runs and is not worth a shard of the nightly:
/// at the nightly's tier this scenario would be ten thousand runs of five nodes for
/// twenty simulated seconds, about as much CPU as one whole shard carries today
/// (D-064), bought against a catch that does not vary.
///
/// Putting it under the four tiers, with the weight D-064's table wants measured on a
/// quiet machine, is owed and is recorded as owed in D-083 and as issue #108 — not
/// quietly taken here. A figure measured on this laptop, with several Stage B slices
/// building on it, would be exactly the incomparable kind D-070 exists to stop.
///
/// **Thirty-two is what this binary runs; two hundred and fifty is what the claim was
/// measured at.** An earlier draft ran eight and said "every seed", and the review of
/// #107 found four seeds in two hundred and fifty where an install never landed. The
/// figure below is the gate's budget; the evidence behind the claim is the 250-seed
/// run recorded in D-083, re-taken after the fixes that review produced — green both
/// with this scenario's writer stopped and with it left running, which is what says a
/// product fix and not a scenario tweak is what moved it.
const SEEDS: u64 = 32;

/// Every one of [`SEEDS`] reaches the path and completes every install; and the claim
/// behind it was measured at 250 (D-083).
///
/// The first clause is the one that matters most: a scenario built to exercise a path
/// is worth nothing if a seed quietly fails to reach it, and `Report::reached` fails
/// the seed rather than letting the rest of the check pass against a silence.
///
/// On one seed in four an install asks for a round of merges as soon as level 0 is over its own limit,
/// so the installs of a late node meet the rounds that the installs before them asked for. A floor
/// says that some seed has such a round.
// D-NNN: the rounds.
#[test]
fn the_correct_node_installs_on_every_seed() {
    // D-216: how often the checks that can have nothing to judge had something.
    let judged = std::sync::Mutex::new((Judged::default(), 0));
    let results = sweep(SEEDS, |seed| {
        let report = correct(seed);
        let had = invariants::judged(&report.records);
        let with_rounds = install::rounds_after_installs(&report.records) > 0;
        let mut t = tally(&judged);
        t.0 += had;
        t.1 += u64::from(with_rounds);
        drop(t);
        report.check()
    });
    let (judged, with_rounds) = judged.into_inner().unwrap();
    println!("install: {judged}");
    println!("install: an install asked for a round on {with_rounds} of {SEEDS} seeds");
    verdict(&results).expect("the correct node passes every seed");
    assert!(with_rounds > 0, "no install asked for a round on any seed");
}

/// The pair (CONTRIBUTING.md). Each mutation is run alone, on the seeds of this tier,
/// and each must be *seen to fail* the check the correct node passes.
///
/// Three of them need more than one range or more than one follower to be wrong about
/// at all, and are marked below. That is the owner's standing demand on this
/// stage: a check this wiring gives more than one range to be wrong about must show
/// the mutation a single-range world could not catch.
#[test]
fn every_wiring_variant_is_caught() {
    // The mutations this scenario's *situation* reaches, each run alone.
    //
    // They are run on three seeds, for the reason `SEEDS` gives: this is a directed
    // scenario whose situation every seed reaches, so the catch does not vary, and the
    // figure printed beside each says so. D-061 asks a tier of an assertion against a
    // *measured rate*, and there is no rate here — each of these is caught on every
    // seed it is run on.
    //
    // Four of the node's wiring variants are not in this list and are caught where
    // they are decided, deterministically and without a simulation:
    // `StepWhileInstalling`, `InstallKeepsTheOldCore` and `InstallHoldsEveryRange` in
    // `ananke_shard::node`, which asserts the node's round without a simulation, and
    // `SnapshotAckToEveryCore` (issue #103) and `InstallSweepsEveryStaging` in
    // `ananke_shard::install`.
    //
    // `VersionDirWithoutRange` and `SweepAcrossRanges` are not here either, and for a
    // different reason: their situation is two ranges taking at *one index*, and one
    // range's sweep running over another's versions, neither of which this scenario
    // produces — the four ranges' indices do not coincide and a sweep only ever runs
    // against its own range's record here. They keep D-075's deterministic checks,
    // which build those situations on purpose. Listing them here would have been a
    // sweep that passes because nothing was injected.
    //
    // `InstallWithoutRepair` is absent for the same reason once removed: the install
    // still *completes* under it — the switch is made, the event is traced — and what
    // it breaks is state machine safety after a crash, which this scenario has no
    // crash arm to reach. It keeps D-075's deterministic check, and the crash arm
    // aimed at the live install's switch belongs to the re-seed slice that owns
    // `Fault::CrashInstalling`.
    let seeds = 0..3u64;
    let caught = [
        // Needs more than one range: with one range on the node, the whole engine
        // directory *is* that range's key intervals and the two takes are the same
        // bytes.
        NodeVariant::TakeCheckpointsTheWholeNode,
        // Needs more than one follower behind the prefix: D-043's rule.
        NodeVariant::CapStreamsSent,
        // Wrong with one range too, and here because issue #96 is.
        NodeVariant::ChunksToTheInbox,
        // The two the reviewer of #107 wrote, which the event-counting check could not
        // see and the state read-back can. Both are wrong with one range too; they are
        // here because "an install completed" and "the right thing was installed" are
        // different claims and this binary is the only place in the tree that makes
        // either.
        NodeVariant::TakeSkipsTheUserKeys,
        NodeVariant::TakeStreamsTheLogToo,
    ];
    for variant in caught {
        let results: Vec<Result<(), String>> = seeds
            .clone()
            .map(|seed| with(seed, variant).check())
            .collect();
        let failed = results.iter().filter(|result| result.is_err()).count();
        let first = results
            .iter()
            .find_map(|result| result.as_ref().err().cloned());
        let total = results.len();
        assert!(
            failed > 0,
            "{variant} was not caught on any of {total} seeds: either the mutation is \
             not reached by this scenario or the check does not see it, and a sweep \
             that only passes may not be injecting the fault at all (CONTRIBUTING.md)"
        );
        println!(
            "install: {variant} caught on {failed}/{total} seeds; first: {}",
            first.unwrap_or_default()
        );
    }
}

/// #120's pair (CONTRIBUTING.md), on the whole of [`SEEDS`]: a node whose receiver
/// answers nothing for a stream it holds while that stream's install is made —
/// `SilentWhileInstalling`, the node before D-127 — is seen to fail the check the correct
/// node passes, and on the clause about the resend bound rather than on another.
///
/// Before D-127 the correct node *was* this variant, and nothing went red: on these
/// seeds it gave up 21 streams on 14 seeds, every receiver up and every install landing
/// regardless, because the sender cannot tell a receiver's silence from a lost chunk.
/// It runs on all thirty-two rather than on `every_wiring_variant_is_caught`'s three
/// because it is caught on fewer than all of them, 16 of 32 on D-127's tree, and three
/// seeds would leave its catch to the draw. At half the seeds, a sweep of 32 misses it
/// fewer than once in 10^9 (D-061). The rate is printed.
///
/// What the variant leaves alone is the sender's reading, which D-127 changes too: a
/// stream whose answer waits in the sender's own queue is no longer counted as
/// unanswered. The silence the variant puts back is still counted under that reading,
/// which is what this test says of it.
// PROPOSED(D-127)
#[test]
fn a_receiver_silent_while_it_installs_has_its_streams_given_up() {
    let results = sweep(SEEDS, |seed| {
        let report = with(seed, NodeVariant::SilentWhileInstalling);
        (report.check(), report.gave_up().len())
    });
    let failed: Vec<&String> = results
        .iter()
        .filter_map(|(result, _)| result.as_ref().err())
        .collect();
    let gave_up: usize = results.iter().map(|(_, gave_up)| gave_up).sum();
    println!(
        "install: SilentWhileInstalling caught on {}/{SEEDS} seeds, {gave_up} streams given up",
        failed.len()
    );
    assert!(
        !failed.is_empty(),
        "SilentWhileInstalling was not caught on any of {SEEDS} seeds: either no stream's \
         install outlasted the resend bound or the check no longer reads the give-up"
    );
    for violation in &failed {
        assert!(
            violation.contains("given up on the resend bound"),
            "SilentWhileInstalling must be caught by the resend bound's clause, not by \
             another: {violation}"
        );
    }
}

/// The most seeds the joiner's re-seed runs at any tier (D-109 §7).
const JOINER_TIER_CAP: u64 = 200;

/// A node that joined and then lost its store (#174's review, B1; D-109 §2;
/// #178): every user range it was a voter of comes back to it through its placeholder's
/// install, quarantined, and it grants no vote or pre-vote afterwards, though the
/// bootstrap node leading the most user ranges is crashed so that those ranges elect and
/// ask it. Before the fix every seed fails (20 of 20 at the gate: seed 0's range 2 not
/// stated quarantined); with it every seed passes. A joiner hosts nothing, so its re-seed refuses and marks nothing (#178): the
/// quarantine its placeholders' installs write on an engine a re-seed built is what keeps
/// a vote its lost replicas cast from being cast again (D-035). Every seed of the tier.
///
/// The tier is capped at [`JOINER_TIER_CAP`], as the re-seed shape's is (D-081): five
/// nodes and 26 simulated seconds a seed weigh about 0.26 cpu s each in release (1 000
/// seeds: 241.9 user + 14.8 sys), so the nightly's ten thousand would be some 2 600 cpu s,
/// more than a whole nightly shard carries. The gate's twenty and CI's hundred run in full;
/// the premerge and the nightly run two hundred. The cap is **approved** (D-109 §7; D-139).
#[test]
fn a_joiner_reseeded_gets_its_replicas_back_quarantined_and_grants_nothing() {
    let seeds = seeds().min(JOINER_TIER_CAP);
    println!(
        "install: the joiner's re-seed: ANANKE_SEEDS={} ran {seeds} seeds \
         (JOINER_TIER_CAP={JOINER_TIER_CAP}, PROPOSED D-109)",
        ananke_sim::seeds()
    );
    // D-216: how often the checks that can have nothing to judge had something.
    let judged = std::sync::Mutex::new((Judged::default(), 0));
    let outcomes = sweep(seeds, |seed| {
        let report = install::run_joiner_reseed(seed);
        let had = invariants::judged(&report.records);
        let with_rounds = install::rounds_after_installs(&report.records) > 0;
        let mut t = tally(&judged);
        t.0 += had;
        t.1 += u64::from(with_rounds);
        drop(t);
        (judge(seed, &report), report.answered_after_refusal())
    });
    let (judged, with_rounds) = judged.into_inner().unwrap();
    println!("install: the joiner's re-seed: {judged}");
    println!(
        "install: the joiner's re-seed: an install asked for a round on {with_rounds} of {seeds} seeds"
    );
    let asked: Vec<usize> = outcomes.iter().map(|(_, asked)| *asked).collect();
    println!(
        "install: a re-seeded joiner over {seeds} seeds answered vote or pre-vote requests \
         after its re-seed, per seed: {asked:?}"
    );
    // The votes were asked: measured on 20 of the first 20 seeds, 4 to 19 requests each.
    // Asserted over the tier, so a run whose joiner is never asked does not pass on
    // nothing.
    assert!(
        asked.iter().any(|asked| *asked > 0),
        "the re-seeded joiner was asked for no vote or pre-vote on any of {seeds} seeds"
    );
    let verdicts: Vec<Result<(), String>> =
        outcomes.into_iter().map(|(outcome, _)| outcome).collect();
    verdict(&verdicts).expect("a re-seeded joiner's replicas come back quarantined on every seed");
}

/// The joiner's re-seed's verdict on one seed.
fn judge(seed: u64, report: &install::JoinerReseed) -> Result<(), String> {
    {
        report.check()?;
        if report.refused_at().is_none() {
            return Err(format!(
                "seed {seed}: node {} was never refused",
                install::JOINER
            ));
        }
        if report.voter_of.is_empty() {
            return Err(format!(
                "seed {seed}: node {} was a voter of no user range when its store was lost",
                install::JOINER
            ));
        }
        let created = report.created_after_refusal();
        let quarantined = report.quarantined_after_refusal();
        for range in &report.voter_of {
            if !created.contains(range) {
                return Err(format!(
                    "seed {seed}: node {} was a voter of range {range} and was not created it \
                     again by an install after its re-seed (created: {created:?})",
                    install::JOINER
                ));
            }
        }
        for range in &created {
            if !quarantined.contains(range) {
                return Err(format!(
                    "seed {seed}: node {}'s range {range}, created by its placeholder's install \
                     after its re-seed, was not stated quarantined (D-035)",
                    install::JOINER
                ));
            }
        }
        match report.granted_after_refusal().as_slice() {
            [] => Ok(()),
            granted => Err(format!(
                "seed {seed}: node {} granted {granted:?} (range, term, pre) after its re-seed",
                install::JOINER
            )),
        }
    }
}
