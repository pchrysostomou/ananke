//! Three nodes with what the program runs, over many seeds (`ananke_sim::own`).
// D-313

use std::collections::BTreeMap;

use ananke_raft::core::Variant;
use ananke_sim::own::{Report, Setup, run};
use ananke_sim::{seeds, sweep, verdict, write_trace};

/// How often the runs came to each thing, and on how many seeds.
type Reached = BTreeMap<&'static str, (u64, u64)>;

/// Each run with what its check says.
type Runs = Vec<(Report, Result<(), String>)>;

/// The runs of `setup` on the first `seeds` seeds, and what they came to. Prints the figures of each.
fn runs(name: &str, seeds: u64, setup: Setup) -> (Runs, Reached) {
    let runs = sweep(seeds, |seed| {
        let mut report = run(seed, setup);
        let checked = report.check();
        if checked.is_err() && name == RIGHT {
            write_trace(&format!("own-{seed}"), &report.jsonl());
        }
        report.records = Vec::new();
        (report, checked)
    });
    let mut reached = Reached::new();
    for (report, _) in &runs {
        println!("{name}: {}", report.figures());
        for (what, times) in &report.reached {
            let of = reached.entry(what).or_default();
            *of = (of.0 + times, of.1 + 1);
        }
    }
    println!("{name}, times and seeds: {reached:?}");
    (runs, reached)
}

/// The name of the runs of the right code. One that fails leaves its trace in `out/`.
const RIGHT: &str = "right";

/// What the runs of the right code have to come to: how often for a hundred seeds, and on how many of them.
/// Each is about half of what 1,000 seeds came to, or two in three where the seed's aim makes sure of it.
const FLOORS: [(&str, u64, u64); 9] = [
    ("elections", 200, 100),
    ("reads by a round", 8_000, 100),
    ("cuts", 700, 40),
    ("flushes", 200, 30),
    ("a node was away past a cut", 15, 15),
    ("logs due", 15, 15),
    ("copies taken", 15, 15),
    ("copies installed", 15, 15),
    ("an old leader was asked", 25, 25),
];

#[test]
fn what_the_program_runs_keeps_its_word_under_faults() {
    let seeds = seeds();
    let (runs, reached) = runs(RIGHT, seeds, Setup::default());
    let checked: Vec<_> = runs.into_iter().map(|(_, checked)| checked).collect();
    verdict(&checked).expect("every check holds on every seed");
    for (what, times, on) in FLOORS {
        let (met, met_on) = reached.get(what).copied().unwrap_or_default();
        assert!(
            met * 100 >= times * seeds && met_on * 100 >= on * seeds,
            "{what}: {met} times on {met_on} of {seeds} seeds, and the floor for a hundred is {times} on {on}"
        );
    }
}

/// How many seeds a broken way runs, in every tier. Two of them are caught only where a run came to one
/// thing, so fewer seeds could miss them, and more would show nothing new.
const BROKEN: u64 = 200;

/// Runs a broken way. On the seeds that came to `needs` its check has to say `says`, on `least` of a hundred
/// at the least. A run that is red for another reason does not count.
fn has_to_be_caught(name: &str, setup: Setup, needs: &str, says: &str, least: u64) {
    let (runs, _) = runs(name, BROKEN, setup);
    let (mut came, mut caught) = (0, 0);
    for (report, checked) in &runs {
        let there = report.reached.contains_key(needs);
        came += u64::from(there);
        match checked {
            Err(why) if why.contains(says) => {
                caught += u64::from(there);
                println!("{name} CAUGHT, {there}: {}", short(why));
            }
            Err(why) => println!("{name} RED FOR ANOTHER REASON: {}", short(why)),
            Ok(()) => {}
        }
    }
    println!("{name}: caught on {caught} of the {came} seeds that count");
    assert!(
        came > 0 && caught * 100 >= least * came,
        "{name}: caught on {caught} of {came} seeds, and {least} of a hundred is the floor"
    );
}

/// The beginning of what a check says. The rest can have a value of 128 KiB in it.
fn short(why: &str) -> String {
    why.chars().take(200).collect()
}

fn with(variant: Variant) -> Setup {
    Setup {
        variants: variant.into(),
        ..Setup::default()
    }
}

/// A node that tells the others of an entry before the entry is on its disk loses what was committed.
#[test]
fn an_entry_that_is_sent_before_it_is_on_the_disk_is_caught() {
    has_to_be_caught(
        "sent before it is on the disk",
        with(Variant::SendBeforePersist),
        "elections",
        "commit majority",
        90,
    );
}

/// A leader that cuts its log past a node and has no copy for it leaves that node behind for ever.
#[test]
fn a_cut_with_nothing_to_send_is_caught_where_a_node_needs_a_copy() {
    has_to_be_caught(
        "nothing to send",
        with(Variant::CutsAndHasNothingToSend),
        "a node was away past a cut",
        "the three replicas did not end level",
        80,
    );
}

/// A follower that cuts nothing holds all that it was ever sent.
#[test]
fn a_follower_that_never_cuts_its_log_is_caught() {
    has_to_be_caught(
        "a follower never cuts",
        with(Variant::FollowerNeverCompacts),
        "logs due",
        "a log stayed above four times its bounds",
        90,
    );
}

/// Why the program answers no read by a lease: the clock of a machine that stood still says that the lease
/// goes on, and another node has led and taken a write (D-296).
#[test]
fn a_lease_is_caught_where_an_old_leader_is_asked() {
    let lease = Setup {
        lease_reads: true,
        ..Setup::default()
    };
    has_to_be_caught(
        "a lease",
        lease,
        "an old leader was asked",
        "linearizability",
        5,
    );
}
