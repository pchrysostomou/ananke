//! The four shapes of `sim/lease.rs` in which a hand-over, a restart or a late loop can lift the
//! promise that a leader's lease rests on, or cut it short (RAFT.md §1, D-215), on one group and
//! on the node. On each seed the correct system passes every check, and the system without the
//! rule runs beside it.

use ananke_raft::core::Variant;
use ananke_sim::lease::{self, Late, Report};
use ananke_sim::raft::Cluster;
use ananke_sim::{VariantOutcome, assert_decided, seeds, sweep, verdict, violations, write_trace};

/// What [`Report::check`] says of the correct system's run. The trace of a run that fails is
/// written.
fn checked(shape: &str, run: &Report) -> Result<(), String> {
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
    let runs = sweep(seeds(), |seed| {
        let run = lease::hand_over(cluster, seed, Variant::Correct);
        let correct = checked("hand-over", &run);
        let by_the_lease = run.reads_at_old().0;
        let run = lease::hand_over(cluster, seed, Variant::LeaseOutlivesHandOver);
        let caught = VariantOutcome::reported(run.checked.check());
        (correct, by_the_lease, caught, run.promises())
    });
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
    let runs = sweep(seeds(), |seed| {
        let run = lease::restart(cluster, seed, Variant::Correct);
        let correct = checked("restart", &run);
        let refused = run.pre_votes().first() == Some(&false);
        let by_the_lease = run.reads_at_old().0;
        let run = lease::restart(cluster, seed, Variant::PromiseForgottenAtStart);
        let caught = VariantOutcome::reported(run.checked.check());
        let broken = VariantOutcome::reported(run.promises());
        ((correct, refused, by_the_lease), (caught, broken))
    });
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
    let runs = sweep(seeds(), |seed| {
        let run = lease::lost_hand_over(cluster, seed, Variant::Correct);
        let correct = checked("lost-hand-over", &run);
        let (reads, stood) = (run.reads_at_old(), run.stood().len());
        let run = lease::lost_hand_over(cluster, seed, Variant::HandOverMarkKept);
        let others = VariantOutcome::reported(run.checked.check());
        ((correct, reads, stood), (run.promises(), others))
    });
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
    let runs = sweep(seeds(), |seed| {
        let run = lease::late_voter(cluster, seed, Variant::Correct, why);
        let correct = checked(&format!("late-{why:?}"), &run);
        let by_the_lease = run.reads_at_old().0;
        let run = lease::late_voter(cluster, seed, Variant::LateTicksAfterMessages, why);
        let caught = VariantOutcome::reported(run.checked.check());
        let broken = VariantOutcome::reported(run.promises());
        (correct, by_the_lease, caught, broken)
    });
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
