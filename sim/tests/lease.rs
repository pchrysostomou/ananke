//! The nine shapes of `sim/lease.rs`, on one group and on the node. In four of them a hand-over, a
//! restart or a late loop can lift the promise that a leader's lease rests on, or cut it short.
//! In two a leader gets an answer to an append of an earlier office (RAFT.md §1, D-215). In two its
//! clock stops with its machine (D-296, D-297). In the last one nothing goes wrong, and a read is
//! answered without a lease (D-297). On each seed the correct system passes every check, and the
//! system without the rule runs beside it.

use std::sync::Mutex;

use ananke_raft::core::Variant;
use ananke_shard::invariants::{self, Judged};
use ananke_sim::lease::{self, Late, Report, Still};
use ananke_sim::raft::Cluster;
use ananke_sim::{
    VariantOutcome, assert_decided, seeds, sweep, tally, verdict, violations, write_trace,
};

/// What [`Report::check`] says of the correct system's run. The trace of a run that fails is
/// written. On the node, `judged` gets what the range layer's checks had to judge that can have
/// nothing: the one-group server has no range layer.
// D-216
fn checked(shape: &str, run: &Report, judged: &Mutex<Judged>) -> Result<(), String> {
    if run.checked.cluster == Cluster::Node {
        let of_the_run = invariants::judged(&run.checked.records);
        *tally(judged) += of_the_run;
    }
    let result = run.check();
    if result.is_err() {
        let name = format!(
            "lease-{shape}-{:?}-{}",
            run.checked.cluster, run.checked.seed
        );
        write_trace(&name, &run.checked.jsonl());
    }
    result
}

/// Prints what [`checked`] added up over the correct node's runs of a shape.
// D-216
fn print_judged(shape: &str, cluster: Cluster, judged: Mutex<Judged>) {
    if cluster == Cluster::Node {
        println!("lease, {shape}: {}", judged.into_inner().unwrap());
    }
}

/// How many of a run's checks say `what`, beside all of them.
fn say(what: &str, cluster: Cluster, caught: &[String], runs: usize) {
    println!(
        "{what}, {cluster:?}: {} of {runs}, the first {:?}",
        caught.len(),
        caught.first()
    );
}

/// A server without one of the rules breaks a promise on some of these seeds, and on some of
/// them the lease that counts on the promise serves a stale read. No other check of the raft
/// sweep fails.
fn breaks_promises(
    variant: &str,
    cluster: Cluster,
    checks: &[VariantOutcome],
    promises: &[VariantOutcome],
) {
    let (stale, broken) = (violations(checks), violations(promises));
    let of = checks.len();
    say(&format!("{variant}, a stale read"), cluster, &stale, of);
    say(
        &format!("{variant}, a broken promise"),
        cluster,
        &broken,
        of,
    );
    assert!(!stale.is_empty() && !broken.is_empty());
    for why in stale {
        assert!(why.contains(": linearizability: "), "{why}");
    }
}

/// A client reads at a leader that handed over, once its successor has answered a write. The
/// lease does not serve that read (#361). While `TimeoutNow` left the lease as it was, it did,
/// and the read missed the write.
fn read_at_a_leader_that_handed_over(cluster: Cluster) {
    let judged = Mutex::new(Judged::default());
    let runs = sweep(seeds(), |seed| {
        let run = lease::hand_over(cluster, seed, Variant::Correct);
        let correct = checked("hand-over", &run, &judged);
        let by_the_lease = run.reads_at_old().0;
        let run = lease::hand_over(cluster, seed, Variant::LeaseOutlivesHandOver);
        let caught = VariantOutcome::reported(run.checked.check());
        (correct, by_the_lease, caught, run.promises())
    });
    print_judged("hand-over", cluster, judged);
    let (mut correct, mut caught, mut promises) = (Vec::new(), Vec::new(), Vec::new());
    for (seed, (verdict, by_the_lease, outcome, kept)) in runs.into_iter().enumerate() {
        assert_eq!(by_the_lease, 0, "seed {seed}: the lease served the read");
        correct.push(verdict);
        caught.push(outcome);
        promises.push(kept);
    }
    verdict(&correct).unwrap();
    verdict(&promises).expect("no promise is broken: the leader counts on one that it lifted");
    let caught = violations(&caught);
    say("LeaseOutlivesHandOver", cluster, &caught, correct.len());
    assert!(!caught.is_empty());
    for why in caught {
        assert!(why.contains(": linearizability: "), "{why}");
    }
}

// D-215
#[test]
fn a_leader_whose_lease_outlives_its_hand_over_is_caught() {
    read_at_a_leader_that_handed_over(Cluster::OneGroup);
}

// D-215
#[test]
fn a_leader_whose_lease_outlives_its_hand_over_is_caught_on_the_node() {
    read_at_a_leader_that_handed_over(Cluster::Node);
}

/// A follower restarts within its promise, and the other one asks it for a vote. It refuses, so
/// the lease that the leader still holds serves no stale read (#362). While a start forgot the
/// promise, it voted.
fn read_at_the_leader_of_a_follower_that_restarted(cluster: Cluster) {
    let judged = Mutex::new(Judged::default());
    let runs = sweep(seeds(), |seed| {
        let run = lease::restart(cluster, seed, Variant::Correct);
        let correct = checked("restart", &run, &judged);
        let refused = run.pre_votes().first() == Some(&false);
        let by_the_lease = run.reads_at_old().0;
        let run = lease::restart(cluster, seed, Variant::PromiseForgottenAtStart);
        let caught = VariantOutcome::reported(run.checked.check());
        let broken = VariantOutcome::reported(run.promises());
        ((correct, refused, by_the_lease), (caught, broken))
    });
    print_judged("restart", cluster, judged);
    let (mut correct, mut caught, mut broken) = (Vec::new(), Vec::new(), Vec::new());
    let mut leased = 0;
    for (seed, ((verdict, refused, by_the_lease), (stale, vote))) in runs.into_iter().enumerate() {
        assert!(refused, "seed {seed}: the first question finds no promise");
        leased += usize::from(by_the_lease > 0);
        correct.push(verdict);
        caught.push(stale);
        broken.push(vote);
    }
    verdict(&correct).unwrap();
    println!("{cluster:?}: the old leader's lease serves a read after the restart on {leased}");
    assert!(leased > 0, "the leader does not hear of the restart");
    breaks_promises("PromiseForgottenAtStart", cluster, &caught, &broken);
}

// D-215
#[test]
fn a_server_that_forgets_its_promise_at_a_start_is_caught() {
    read_at_the_leader_of_a_follower_that_restarted(Cluster::OneGroup);
}

// D-215
#[test]
fn a_server_that_forgets_its_promise_at_a_start_is_caught_on_the_node() {
    read_at_the_leader_of_a_follower_that_restarted(Cluster::Node);
}

/// The server that the leader asked loses its election, and stands again in a later term, for
/// which nobody asked it. Its vote requests carry no mark then (#361), and so its voters keep
/// their promises. While the mark was kept they carried it, on just the seeds on which that
/// server stands again. With three servers that does no harm that another check sees.
fn election_after_a_lost_hand_over(cluster: Cluster) {
    let judged = Mutex::new(Judged::default());
    let runs = sweep(seeds(), |seed| {
        let run = lease::lost_hand_over(cluster, seed, Variant::Correct);
        let correct = checked("lost-hand-over", &run, &judged);
        let (reads, stood) = (run.reads_at_old(), run.stood().len());
        let run = lease::lost_hand_over(cluster, seed, Variant::HandOverMarkKept);
        let others = VariantOutcome::reported(run.checked.check());
        ((correct, reads, stood), (run.promises(), others))
    });
    print_judged("lost-hand-over", cluster, judged);
    let seeds = runs.len();
    let (mut correct, mut caught, mut others) = (Vec::new(), Vec::new(), Vec::new());
    for (seed, ((verdict, reads, stood), (marks, rest))) in runs.into_iter().enumerate() {
        assert_eq!(
            reads,
            (0, 1),
            "seed {seed}: a round serves the read that comes after the hand-over"
        );
        assert_eq!(
            marks.is_err(),
            stood > 1,
            "seed {seed}: it stood {stood} times, and the check says {marks:?}"
        );
        correct.push(verdict);
        caught.extend(marks.err());
        others.push(rest);
    }
    verdict(&correct).unwrap();
    say("HandOverMarkKept", cluster, &caught, seeds);
    assert!(!caught.is_empty(), "the server that lost never stood again");
    assert_decided(&others);
    assert_eq!(violations(&others), [""; 0]);
}

// D-215
#[test]
fn a_server_that_keeps_the_mark_of_a_lost_hand_over_is_caught() {
    election_after_a_lost_hand_over(Cluster::OneGroup);
}

// D-215
#[test]
fn a_server_that_keeps_the_mark_of_a_lost_hand_over_is_caught_on_the_node() {
    election_after_a_lost_hand_over(Cluster::Node);
}

/// A follower's loop is late, and heartbeats wait for it. It steps the ticks that were due before
/// them first. So its promise is as long as the leader takes it to be, and the lease has ended
/// when another leader is elected (#367). While the lot said which came first, those ticks could
/// be counted against the promise, and it ended while the lease ran.
fn read_at_the_leader_of_a_late_follower(cluster: Cluster, why: Late) {
    let judged = Mutex::new(Judged::default());
    let shape = format!("late-{why:?}");
    let runs = sweep(seeds(), |seed| {
        let run = lease::late_voter(cluster, seed, Variant::Correct, why);
        let correct = checked(&shape, &run, &judged);
        let by_the_lease = run.reads_at_old().0;
        let run = lease::late_voter(cluster, seed, Variant::LateTicksAfterMessages, why);
        let caught = VariantOutcome::reported(run.checked.check());
        let broken = VariantOutcome::reported(run.promises());
        (correct, by_the_lease, caught, broken)
    });
    print_judged(&shape, cluster, judged);
    let (mut correct, mut caught, mut broken) = (Vec::new(), Vec::new(), Vec::new());
    for (seed, (verdict, by_the_lease, stale, vote)) in runs.into_iter().enumerate() {
        assert_eq!(by_the_lease, 0, "seed {seed}: the lease served the read");
        correct.push(verdict);
        caught.push(stale);
        broken.push(vote);
    }
    verdict(&correct).unwrap();
    let name = format!("LateTicksAfterMessages, {why:?}");
    breaks_promises(&name, cluster, &caught, &broken);
}

// D-215
#[test]
fn a_server_that_was_slow_to_write_and_counts_old_ticks_is_caught() {
    read_at_the_leader_of_a_late_follower(Cluster::OneGroup, Late::SlowWrite);
}

// D-215
#[test]
fn a_server_that_stood_still_and_counts_old_ticks_is_caught() {
    read_at_the_leader_of_a_late_follower(Cluster::OneGroup, Late::StoodStill);
}

// D-215
#[test]
fn a_server_that_stood_still_and_counts_old_ticks_is_caught_on_the_node() {
    read_at_the_leader_of_a_late_follower(Cluster::Node, Late::StoodStill);
}

/// A leader hears an answer to a heartbeat that its last process sent. It takes nothing from it,
/// so its lease has ended when another leader is elected (#374). While it counted that answer,
/// its lease lasted for about as long as its last process had been up. No promise is broken
/// then: the leader counts on one that nobody made.
fn read_at_a_leader_that_led_before(cluster: Cluster) {
    let judged = Mutex::new(Judged::default());
    let runs = sweep(seeds(), |seed| {
        let run = lease::earlier_office(cluster, seed, Variant::Correct);
        let correct = checked("earlier-office", &run, &judged);
        let (by_the_lease, late) = (run.reads_at_old().0, run.late_answers());
        let run = lease::earlier_office(cluster, seed, Variant::AnswerToAnEarlierTermCounts);
        let caught = VariantOutcome::reported(run.checked.check());
        ((correct, by_the_lease, late), (caught, run.promises()))
    });
    print_judged("earlier-office", cluster, judged);
    let (mut correct, mut caught, mut promises) = (Vec::new(), Vec::new(), Vec::new());
    for (seed, ((verdict, by_the_lease, late), (stale, kept))) in runs.into_iter().enumerate() {
        assert!(late > 0, "seed {seed}: the heartbeat gets no late answer");
        assert_eq!(by_the_lease, 0, "seed {seed}: the lease served the read");
        correct.push(verdict);
        caught.push(stale);
        promises.push(kept);
    }
    verdict(&correct).unwrap();
    verdict(&promises).expect("no promise is broken");
    let caught = violations(&caught);
    say(
        "AnswerToAnEarlierTermCounts",
        cluster,
        &caught,
        correct.len(),
    );
    assert!(!caught.is_empty());
    for why in caught {
        assert!(why.contains(": linearizability: "), "{why}");
    }
}

// D-215
#[test]
fn a_leader_that_counts_an_answer_to_an_earlier_office_is_caught() {
    read_at_a_leader_that_led_before(Cluster::OneGroup);
}

// D-215
#[test]
fn a_leader_that_counts_an_answer_to_an_earlier_office_is_caught_on_the_node() {
    read_at_a_leader_that_led_before(Cluster::Node);
}

/// The first append of a new group comes when its leader leads for the second time, and one of
/// the three servers is down. The group commits all the same (#374). While the leader took the
/// answer for one to its present office, it waited for a snapshot of a log in which nothing was
/// committed, and nothing ever was.
fn group_whose_first_append_comes_late(cluster: Cluster) {
    let judged = Mutex::new(Judged::default());
    let runs = sweep(seeds(), |seed| {
        let correct = lease::late_first_append(cluster, seed, Variant::Correct).map_or_else(
            || Err(format!("seed {seed}: the group commits nothing")),
            |run| checked("late-first-append", &run, &judged),
        );
        let variant = Variant::AnswerToAnEarlierTermCounts;
        let commits = lease::late_first_append(cluster, seed, variant).is_some();
        (correct, commits)
    });
    print_judged("late-first-append", cluster, judged);
    let (correct, commits): (Vec<_>, Vec<bool>) = runs.into_iter().unzip();
    verdict(&correct).unwrap();
    let stuck = commits.iter().filter(|commits| !**commits).count();
    let of = correct.len();
    println!("AnswerToAnEarlierTermCounts, {cluster:?}: {stuck} of {of} commit nothing");
    assert!(stuck > 0);
}

// D-215
#[test]
fn a_group_whose_first_append_comes_late_commits() {
    group_whose_first_append_comes_late(Cluster::OneGroup);
}

// D-215
#[test]
fn a_group_whose_first_append_comes_late_commits_on_the_node() {
    group_whose_first_append_comes_late(Cluster::Node);
}

/// A leader that is cut off stands still, and goes on once its successor has answered a write. A
/// client reads there. If its clock stood still with it, its lease answers, and the read misses the
/// write (#356): so does a server on a machine that sleeps or is paused. If its clock ran on, the
/// lease has ended. And if no lease answers reads, the read waits for a majority that does not
/// come, whatever the clock did, and a round serves the next one at the successor. Only there do
/// reads share rounds (D-297). No promise is broken in any of the three: it runs out, and the leader
/// does not know.
fn read_at_a_leader_that_stood_still(cluster: Cluster) {
    let judged = Mutex::new(Judged::default());
    let runs = sweep(seeds(), |seed| {
        let run = |still, lease_reads| {
            let run = lease::stood_still(cluster, seed, still, lease_reads);
            let asked = run.asked_once_it_went_on();
            assert!(asked, "seed {seed}: nobody reads there once it goes on");
            run
        };
        let clock_runs = run(Still::ClockRuns, true);
        let lease_off = run(Still::ClockStops, false);
        let correct = [
            checked("stood-still-clock-runs", &clock_runs, &judged),
            checked("stood-still-lease-off", &lease_off, &judged),
        ];
        let shared = (clock_runs.shared_rounds(), lease_off.shared_rounds());
        assert!(
            shared.0 == 0 && shared.1 > 0,
            "seed {seed}: reads share rounds where no lease answers them, and only there: {shared:?}"
        );
        let by_the_lease = (clock_runs.reads_at_old().0, lease_off.reads());
        let stale = run(Still::ClockStops, true);
        let caught = VariantOutcome::reported(stale.checked.check());
        (correct, by_the_lease, caught, stale.promises())
    });
    print_judged("stood-still", cluster, judged);
    let (mut correct, mut caught, mut promises) = (Vec::new(), Vec::new(), Vec::new());
    for (seed, (verdicts, (clock_runs, (leased, rounds)), stale, kept)) in
        runs.into_iter().enumerate()
    {
        assert_eq!(clock_runs, 0, "seed {seed}: the lease served the read");
        assert_eq!(
            leased, 0,
            "seed {seed}: a lease served a read, and it is off"
        );
        assert!(rounds > 0, "seed {seed}: no round serves reads either");
        correct.extend(verdicts);
        caught.push(stale);
        promises.push(kept);
    }
    verdict(&correct).unwrap();
    verdict(&promises).expect("no promise is broken: they run out");
    let of = caught.len();
    let caught = violations(&caught);
    say("the clock stops and the lease is on", cluster, &caught, of);
    assert!(!caught.is_empty());
    for why in caught {
        assert!(why.contains(": linearizability: "), "{why}");
    }
}

// D-296
#[test]
fn a_leader_that_reads_by_its_lease_after_its_clock_stood_still_is_caught() {
    read_at_a_leader_that_stood_still(Cluster::OneGroup);
}

// D-296
#[test]
fn a_leader_that_reads_by_its_lease_after_its_clock_stood_still_is_caught_on_the_node() {
    read_at_a_leader_that_stood_still(Cluster::Node);
}

/// No lease answers reads. A tick's heartbeat leaves the leader, and its machine stands still at that
/// moment, with its clock. Its successor answers a write. The machine goes on and takes a read at
/// the reading at which the heartbeat left, and then the answer to that heartbeat comes. It says
/// nothing about the read, which waits for a round of its own. A leader that goes by the reading
/// alone takes it for a confirmation, and the read misses the write.
fn read_behind_a_heartbeat_from_before_a_standstill(cluster: Cluster) {
    let judged = Mutex::new(Judged::default());
    let runs = sweep(seeds(), |seed| {
        let run = |variant| {
            let run = lease::stood_still_after_a_heartbeat(cluster, seed, variant);
            assert_eq!(run.reads().0, 0, "seed {seed}: a lease served a read");
            run
        };
        let correct = run(Variant::Correct);
        let early = run(Variant::HeartbeatAtTheReadsReadingCounts);
        (
            checked("stood-still-after-a-heartbeat", &correct, &judged),
            VariantOutcome::reported(early.checked.check()),
            [correct.promises(), early.promises()],
        )
    });
    print_judged("stood-still-after-a-heartbeat", cluster, judged);
    let (mut correct, mut caught, mut promises) = (Vec::new(), Vec::new(), Vec::new());
    for (passed, stale, kept) in runs {
        correct.push(passed);
        caught.push(stale);
        promises.extend(kept);
    }
    verdict(&correct).unwrap();
    verdict(&promises).expect("no promise is broken: they run out");
    let of = caught.len();
    let caught = violations(&caught);
    say(
        "a heartbeat at the read's reading counts",
        cluster,
        &caught,
        of,
    );
    assert!(!caught.is_empty());
    for why in caught {
        assert!(why.contains(": linearizability: "), "{why}");
    }
}

// D-297
#[test]
fn a_read_confirmed_by_a_heartbeat_from_before_a_standstill_is_caught() {
    read_behind_a_heartbeat_from_before_a_standstill(Cluster::OneGroup);
}

// D-297
#[test]
fn a_read_confirmed_by_a_heartbeat_from_before_a_standstill_is_caught_on_the_node() {
    read_behind_a_heartbeat_from_before_a_standstill(Cluster::Node);
}

/// Nothing goes wrong, and no lease answers reads. A client reads at the leader, and the round that
/// begins for the read leaves at the reading at which the read came. What its appends carry says all
/// the same that they left after the read, so their answers confirm it. If they carried the clock's
/// reading alone, the read would wait for the next heartbeat. It would get the right answer, so the
/// checks of the sweep say nothing.
fn read_at_a_leader_without_a_lease(cluster: Cluster) {
    let judged = Mutex::new(Judged::default());
    let runs = sweep(seeds(), |seed| {
        let run = |variant| lease::read_by_its_round(cluster, seed, variant);
        let correct = run(Variant::Correct);
        let late = run(Variant::ReadMissesItsOwnRound);
        let passed = checked("read-by-its-round", &correct, &judged)
            .and_then(|()| correct.reads_by_their_rounds())
            .and_then(|()| late.check());
        (
            passed,
            VariantOutcome::reported(late.reads_by_their_rounds()),
        )
    });
    print_judged("read-by-its-round", cluster, judged);
    let (correct, caught): (Vec<_>, Vec<_>) = runs.into_iter().unzip();
    verdict(&correct).unwrap();
    let of = caught.len();
    let caught = violations(&caught);
    say("a read misses its own round", cluster, &caught, of);
    assert!(!caught.is_empty());
    for why in caught {
        assert!(why.contains(": a read misses its own round: "), "{why}");
    }
}

// D-297
#[test]
fn a_read_that_misses_its_own_round_is_caught() {
    read_at_a_leader_without_a_lease(Cluster::OneGroup);
}

// D-297
#[test]
fn a_read_that_misses_its_own_round_is_caught_on_the_node() {
    read_at_a_leader_without_a_lease(Cluster::Node);
}
