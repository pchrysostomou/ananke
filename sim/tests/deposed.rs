//! A deposed leader re-seeds the voter that elected its successor (issue #348): the
//! scenario of `sim/deposed.rs` under each of its setups, and what the sweeps of today
//! reach of it.
//!
//! The tests that measure print and assert only that the scenario did what it says. Four ask
//! for the property, and one asks that the leader as it was built breaks it and is reported.

use std::collections::BTreeMap;
use std::time::Duration;

use ananke_raft::core::Variant;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;
use ananke_sim::deposed::{self, Away, Clocks, Election, Exposure, Outcome, Setup, Still, Weather};
use ananke_sim::raft::{self, Cluster};
use ananke_sim::{seeds, shard, sweep};

/// What is kept of one run.
struct Row {
    seed: u64,
    line: String,
    outcome: Outcome,
    phase: u64,
    situation: bool,
    answered: bool,
    second: Option<f64>,
    findings: Vec<(&'static str, String)>,
    first: Option<String>,
    check: Result<(), String>,
}

/// Whether the run got into the situation of issue #348: a store lost that had voted in a
/// term above that of a leader still in office.
fn reached(report: &deposed::Report) -> bool {
    deposed::exposure(&report.records, raft::SERVERS)
        .losses
        .iter()
        .any(|loss| loss.outvoted.is_some())
}

/// The value at `share` of the sorted `values`.
fn quantile(values: &mut [f64], share: f64) -> f64 {
    if values.is_empty() {
        return f64::NAN;
    }
    values.sort_by(f64::total_cmp);
    let last = values.len() - 1;
    values[(last as f64 * share).round() as usize]
}

/// Runs `setup` on every seed and prints what became of the old leader and which checks
/// reported it.
fn trial(name: &str, setup: Setup) -> Vec<Row> {
    let rows: Vec<Row> = sweep(seeds(), |seed| {
        let report = deposed::run(seed, setup, Variant::Correct);
        let m = report.milestones();
        let since_cut = |t: ananke_env::Instant| {
            report
                .cut
                .map(|cut| t.duration_since(cut).as_secs_f64() * 1000.0)
        };
        let first = report.first_report().map(|(record, why)| {
            format!(
                "{:?} ms after the cut, at {:?}: {why}",
                since_cut(record.at),
                record.event
            )
        });
        Row {
            seed,
            line: report.line(),
            outcome: report.outcome(),
            phase: u64::try_from(report.phase.as_millis()).expect("small"),
            situation: reached(&report),
            answered: m.answered.is_some(),
            second: m.second.and_then(since_cut),
            findings: report.findings(),
            first,
            check: report.check(),
        }
    });
    let count = |outcome: Outcome| rows.iter().filter(|r| r.outcome == outcome).count();
    let twice: Vec<&Row> = rows
        .iter()
        .filter(|r| r.outcome == Outcome::CommittedTwice)
        .collect();
    let mut undone: BTreeMap<&str, usize> = BTreeMap::new();
    for row in &rows {
        if let Outcome::Undone(why) = row.outcome {
            *undone.entry(why).or_default() += 1;
        }
    }
    println!("== {name}: {setup:?}");
    println!(
        "   {} seeds, {} of them with the old leader in office when the store was refused: {} \
         COMMITTED TWICE, {} left office without, {} neither, undone {undone:?}",
        rows.len(),
        rows.iter().filter(|r| r.situation).count(),
        twice.len(),
        count(Outcome::LeftOffice),
        count(Outcome::Neither),
    );
    let mut phases: BTreeMap<u64, (usize, usize)> = BTreeMap::new();
    for row in &rows {
        if matches!(row.outcome, Outcome::Undone(_)) {
            continue;
        }
        let at = phases.entry(row.phase / 10 * 10).or_default();
        at.0 += usize::from(row.outcome == Outcome::CommittedTwice);
        at.1 += 1;
    }
    println!(
        "   twice of all, by the window's phase at the cut in ms: {}",
        phases
            .iter()
            .map(|(phase, (n, of))| format!("{phase}: {n}/{of}"))
            .collect::<Vec<_>>()
            .join(", ")
    );
    let mut seconds: Vec<f64> = twice.iter().filter_map(|r| r.second).collect();
    if !seconds.is_empty() {
        println!(
            "   ms from the cut to the second commit: least {:.1}, median {:.1}, most {:.1}",
            quantile(&mut seconds, 0.0),
            quantile(&mut seconds, 0.5),
            quantile(&mut seconds, 1.0)
        );
    }
    let mut reported: BTreeMap<&str, (usize, &Row, &str)> = BTreeMap::new();
    for row in &twice {
        for (check, why) in &row.findings {
            reported.entry(check).or_insert((0, row, why)).0 += 1;
        }
    }
    if !twice.is_empty() {
        println!(
            "   the old leader's client was told that its write is done on {} of the {}",
            twice.iter().filter(|r| r.answered).count(),
            twice.len()
        );
        println!(
            "   of the {}, by check: {}",
            twice.len(),
            deposed::CHECKS
                .iter()
                .map(|check| format!("{check} {}", reported.get(check).map_or(0, |r| r.0)))
                .collect::<Vec<_>>()
                .join(", ")
        );
    }
    for (check, (_, row, why)) in &reported {
        println!("   {check}, seed {}: {why}", row.seed);
    }
    if let Some(row) = twice.first() {
        println!(
            "   the running checker first reports seed {}: {}",
            row.seed,
            row.first.as_deref().unwrap_or("nothing")
        );
        println!(
            "   the raft sweep's own check of seed {}: {:?}",
            row.seed, row.check
        );
    }
    let silent: Vec<u64> = twice
        .iter()
        .filter(|r| r.findings.is_empty())
        .map(|r| r.seed)
        .collect();
    println!("   committed twice and reported by no check: {silent:?}");
    for row in rows
        .iter()
        .filter(|r| r.outcome != Outcome::CommittedTwice && !r.findings.is_empty())
        .take(3)
    {
        println!(
            "   REPORTED WITHOUT A SECOND COMMIT: {} {:?}",
            row.line, row.findings
        );
    }
    for row in rows
        .iter()
        .filter(|r| r.outcome != Outcome::CommittedTwice && r.findings.is_empty())
        .filter(|r| r.check.is_err())
        .take(3)
    {
        println!(
            "   the sweep's check alone: seed {}: {:?}",
            row.seed, row.check
        );
    }
    for row in rows.iter().take(8) {
        println!("   {}", row.line);
    }
    for row in twice.iter().filter(|r| r.seed >= 8).take(8) {
        println!("   {}", row.line);
    }
    rows
}

/// Prints the records that tell the first run of `rows` that committed twice.
fn tell(name: &str, setup: Setup, rows: &[Row]) {
    let Some(row) = rows.iter().find(|r| r.outcome == Outcome::CommittedTwice) else {
        println!("-- {name}: no seed to tell");
        return;
    };
    println!("-- {name}: seed {}, from 40 ms before the cut", row.seed);
    let report = deposed::run(row.seed, setup, Variant::Correct);
    for line in report.story().iter().take(260) {
        println!("   {line}");
    }
}

fn plain(election: Election) -> Setup {
    Setup::plain(election)
}

/// What the issue asks first: partitions, a crash with a lost store, a restart, and
/// delays of one to ten milliseconds. Every clock is within the lease's bound and
/// nothing stands still.
#[test]
fn with_no_pause_on_one_group() {
    let transfer = plain(Election::Transfer);
    let rows = trial("transfer", transfer);
    tell("transfer", transfer, &rows);
    let timeout = plain(Election::Timeout);
    let rows = trial("timeout", timeout);
    tell("timeout", timeout, &rows);
    for election in [Election::Transfer, Election::Timeout] {
        trial(
            "on the sweep's disk",
            Setup {
                weather: Weather::SweepDisk,
                ..plain(election)
            },
        );
        trial(
            "the new leader crashes with the voter",
            Setup {
                away: Away::Down,
                ..plain(election)
            },
        );
    }
}

/// What must not commit twice: the voter keeps its store, or the new leader still reaches
/// the old one.
#[test]
fn the_controls_on_one_group() {
    let transfer = plain(Election::Transfer);
    for (name, setup) in [
        (
            "the voter keeps its store",
            Setup {
                lost: false,
                ..transfer
            },
        ),
        (
            "only the link of the new leader and the voter is cut",
            Setup {
                away: Away::OnlyTheVoter,
                ..transfer
            },
        ),
        (
            "every link is up again",
            Setup {
                away: Away::Nothing,
                ..transfer
            },
        ),
    ] {
        let rows = trial(name, setup);
        if !setup.lost {
            assert!(
                rows.iter()
                    .all(|r| r.outcome != Outcome::CommittedTwice && r.findings.is_empty()),
                "a voter that kept its store let two entries commit"
            );
        }
    }
}

/// The clocks a quarter of the raft sweep's seeds draw: the old leader's slow, the others'
/// fast.
#[test]
fn with_a_slow_leader_on_one_group() {
    for election in [Election::Transfer, Election::Timeout] {
        for weather in [Weather::Calm, Weather::SweepDisk, Weather::Sweep] {
            let setup = Setup {
                clocks: Clocks::SlowLeader,
                weather,
                ..plain(election)
            };
            trial("a slow leader", setup);
        }
    }
    for election in [Election::Transfer, Election::Timeout] {
        trial(
            "clocks in the bound, everything else the sweep's",
            Setup {
                weather: Weather::Sweep,
                ..plain(election)
            },
        );
    }
}

/// The old leader's clock, its tasks or both stand still from the cut on, and the new one
/// is elected by a timeout.
#[test]
fn with_a_leader_that_stands_still_on_one_group() {
    let half = Duration::from_millis(500);
    for (still, for_) in [
        (Still::Machine, half),
        (Still::Machine, Duration::from_secs(3)),
        (Still::Clock, half),
        (Still::Tasks, half),
        (Still::Tasks, Duration::from_millis(250)),
    ] {
        for weather in [Weather::Calm, Weather::SweepDisk] {
            let setup = Setup {
                pause: Some((still, for_)),
                weather,
                ..plain(Election::Timeout)
            };
            let rows = trial("something stands still", setup);
            if (still, for_, weather) == (Still::Machine, half, Weather::Calm) {
                tell("a suspended machine", setup, &rows);
            }
        }
    }
}

/// The same on the node of SHARD.md §4, for its first user range.
#[test]
fn on_the_node() {
    let on = |setup: Setup| Setup {
        cluster: Cluster::Node,
        ..setup
    };
    let transfer = on(plain(Election::Transfer));
    let rows = trial("the node: transfer", transfer);
    tell("the node: transfer", transfer, &rows);
    trial("the node: timeout", on(plain(Election::Timeout)));
    trial(
        "the node: transfer on the sweep's disk",
        on(Setup {
            weather: Weather::SweepDisk,
            ..plain(Election::Transfer)
        }),
    );
    trial(
        "the node: timeout on the sweep's disk",
        on(Setup {
            weather: Weather::SweepDisk,
            ..plain(Election::Timeout)
        }),
    );
    trial(
        "the node: a slow leader, everything the sweep's",
        on(Setup {
            weather: Weather::Sweep,
            clocks: Clocks::SlowLeader,
            ..plain(Election::Timeout)
        }),
    );
    trial(
        "the node: a suspended machine",
        on(Setup {
            pause: Some((Still::Machine, Duration::from_millis(500))),
            ..plain(Election::Timeout)
        }),
    );
}

/// The property, on `setup`: no seed's checks report anything. It also asks that the
/// scenario still gets where issue #348 begins, on nine seeds in ten, so that a schedule
/// that has drifted away from it does not pass for a fix.
fn holds(setup: Setup) {
    let runs = sweep(seeds(), |seed| {
        let report = deposed::run(seed, setup, Variant::Correct);
        (reached(&report), report.check().err())
    });
    let there = runs.iter().filter(|(there, _)| *there).count();
    assert!(
        there * 10 >= runs.len() * 9,
        "{setup:?}: only {there} of {} seeds lost the store that had voted the old leader out \
         while that one was in office",
        runs.len()
    );
    let failed: Vec<&String> = runs.iter().filter_map(|(_, why)| why.as_ref()).collect();
    let mut kinds: BTreeMap<&str, (usize, &String)> = BTreeMap::new();
    for why in &failed {
        let kind = why.split(':').nth(1).unwrap_or("").trim();
        kinds.entry(kind).or_insert((0, why)).0 += 1;
    }
    assert!(
        failed.is_empty(),
        "{setup:?}: {} of {} seeds, by the check that reports first: {kinds:#?}",
        failed.len(),
        runs.len(),
    );
}

/// The setup with the voter's store kept: the same crash, the same links, nothing lost.
/// No check may report anything on any seed.
fn holds_with_the_store_kept(setup: Setup) {
    let kept = Setup {
        lost: false,
        ..setup
    };
    let runs = sweep(seeds(), |seed| {
        (
            seed,
            deposed::run(seed, kept, Variant::Correct).check().err(),
        )
    });
    let failed: Vec<_> = runs.iter().filter(|(_, why)| why.is_some()).collect();
    assert!(
        failed.is_empty(),
        "{kept:?}: {} of {} seeds; the first: {:?}",
        failed.len(),
        runs.len(),
        failed.first()
    );
}

/// The two ways to the schedule that need nothing to stand still: the operator's transfer,
/// with clocks in the bound, and a leader on a slow clock, outlived by an election timeout.
fn by_transfer() -> Setup {
    plain(Election::Transfer)
}

fn by_a_slow_clock() -> Setup {
    Setup {
        clocks: Clocks::SlowLeader,
        ..plain(Election::Timeout)
    }
}

/// `setup` on the node.
fn on_node(setup: Setup) -> Setup {
    Setup {
        cluster: Cluster::Node,
        ..setup
    }
}

/// The property on one group. It fails until issue #348 is fixed, as the next three do.
#[test]
fn no_deposed_leader_commits_through_the_voter_it_reseeds() {
    holds(by_transfer());
}

/// The same with a slow leader: a fix that only ends the office of a leader that hands over
/// passes the test above and not this one.
#[test]
fn no_slow_deposed_leader_commits_through_the_voter_it_reseeds() {
    holds(by_a_slow_clock());
}

/// The property on the node.
#[test]
fn no_deposed_leader_of_a_range_commits_through_the_node_it_reseeds() {
    holds(on_node(by_transfer()));
}

/// The same with a slow leader.
#[test]
fn no_slow_deposed_leader_of_a_range_commits_through_the_node_it_reseeds() {
    holds(on_node(by_a_slow_clock()));
}

/// What the four above are worth: the leader as it was built counts the voter's first
/// answer, commits beside the leader that the voter's lost store had elected, and the check
/// of commits reports it at that very commit.
#[test]
fn the_leader_as_built_is_reported_at_the_commit_it_makes_through_the_voter_it_reseeds() {
    for setup in [
        by_transfer(),
        by_a_slow_clock(),
        on_node(by_transfer()),
        on_node(by_a_slow_clock()),
    ] {
        let runs = sweep(seeds(), |seed| {
            let report = deposed::run(seed, setup, Variant::ReseededCountsAtOnce);
            let old = report.cast.map(|cast| cast.old);
            let elsewhere = match report.first_report() {
                Some((record, why))
                    if why.starts_with("commit majority: ")
                        && why.contains("only in a store built after its first was lost")
                        && matches!(
                            &record.event,
                            ananke_env::TraceEvent::RaftCommit { server, .. } if Some(*server) == old
                        ) =>
                {
                    None
                }
                first => Some(format!(
                    "{}\n      first: {:?}",
                    report.line(),
                    first.map(|(record, why)| (&record.event, why))
                )),
            };
            (seed, report.outcome() == Outcome::CommittedTwice, elsewhere)
        });
        let twice = runs.iter().filter(|r| r.1).count();
        let missed: Vec<&String> = runs
            .iter()
            .filter(|r| r.1)
            .filter_map(|r| r.2.as_ref())
            .collect();
        println!(
            "== {setup:?}: {twice} of {} seeds commit twice; {} first reported elsewhere",
            runs.len(),
            missed.len()
        );
        for line in missed.iter().take(6) {
            println!("   {line}");
        }
        assert!(
            twice * 10 >= runs.len() * 8,
            "{setup:?}: only {twice} of {} seeds commit twice",
            runs.len()
        );
        assert!(missed.is_empty(), "{setup:?}: {}", missed.len());
    }
}

/// The control of the four absence tests above.
#[test]
fn a_voter_that_keeps_its_store_lets_no_deposed_leader_commit() {
    for setup in [by_transfer(), by_a_slow_clock()] {
        holds_with_the_store_kept(setup);
        holds_with_the_store_kept(on_node(setup));
    }
}

/// Not issue #348, but met on the way to it: the leader that asked another to take over
/// still serves reads by its lease, whose promises the transfer has voided (D-028). Cut
/// off as the other stands, it answers a read with the value from before a write that the
/// new leader has already acknowledged. No crash, no lost store, clocks in the bound.
#[test]
fn a_read_by_the_lease_of_a_leader_that_handed_over() {
    for election in [Election::Transfer, Election::Timeout] {
        for after in [0, 10, 20, 40] {
            let setup = Setup {
                read_at_the_old: Some(Duration::from_millis(after)),
                ..plain(election)
            };
            let runs = sweep(seeds(), |seed| {
                let report = deposed::run(seed, setup, Variant::Correct);
                let by_lease = report.cast.is_some_and(|cast| {
                    report.records.iter().any(|r| {
                        matches!(
                            &r.event,
                            ananke_env::TraceEvent::RaftRead { server, lease: true, .. }
                                if *server == cast.old && Some(r.at) > report.cut
                        )
                    })
                });
                (seed, report.undone, by_lease, report.findings())
            });
            let reported: Vec<_> = runs.iter().filter(|r| !r.3.is_empty()).collect();
            println!(
                "== a read at the old leader {after} ms after the new one acknowledged a write, \
                 elected by {election:?}: {} seeds, undone {}, served by the old lease {}, \
                 reported {}; the first: {:?}",
                runs.len(),
                runs.iter().filter(|r| r.1.is_some()).count(),
                runs.iter().filter(|r| r.2).count(),
                reported.len(),
                reported.first().map(|r| (r.0, &r.3))
            );
        }
    }
}

/// Prints what `runs` of a sweep reached.
fn show(name: &str, runs: &[(u64, Exposure)]) {
    let ms = |d: Duration| d.as_secs_f64() * 1000.0;
    let stays: Vec<_> = runs
        .iter()
        .flat_map(|(seed, e)| e.stays.iter().map(move |s| (*seed, s)))
        .collect();
    let losses: Vec<_> = runs
        .iter()
        .flat_map(|(seed, e)| e.losses.iter().map(move |l| (*seed, l)))
        .collect();
    println!("== {name}: {} runs", runs.len());
    println!(
        "   deposed leaders still in office: {} in {} runs",
        stays.len(),
        runs.iter().filter(|(_, e)| !e.stays.is_empty()).count()
    );
    let mut lengths: Vec<f64> = stays
        .iter()
        .map(|(_, s)| ms(s.until.duration_since(s.from)))
        .collect();
    let mut both: Vec<f64> = stays
        .iter()
        .map(|(_, s)| ms(s.third_reaches_both))
        .collect();
    println!(
        "   how long, ms: median {:.1}, p90 {:.1}, most {:.1}; over 100 ms: {}, over 200 ms: {}",
        quantile(&mut lengths, 0.5),
        quantile(&mut lengths, 0.9),
        quantile(&mut lengths, 1.0),
        lengths.iter().filter(|&&l| l > 100.0).count(),
        lengths.iter().filter(|&&l| l > 200.0).count(),
    );
    println!(
        "   the third server linked with both leaders at once: in {} of them; ms: median {:.1}, \
         p90 {:.1}, most {:.1}",
        both.iter().filter(|&&b| b > 0.0).count(),
        quantile(&mut both, 0.5),
        quantile(&mut both, 0.9),
        quantile(&mut both, 1.0)
    );
    println!(
        "   the third server linked with the new leader first and then with the old one alone: {}",
        stays.iter().filter(|(_, s)| s.third_moves_over).count()
    );
    println!(
        "   crashes of the third server in them: {}",
        stays.iter().map(|(_, s)| s.third_crashes).sum::<usize>()
    );
    println!(
        "   lost stores, once per replica: {} in {} runs",
        losses.len(),
        runs.iter().filter(|(_, e)| !e.losses.is_empty()).count()
    );
    let mut near: Vec<f64> = losses
        .iter()
        .filter_map(|(_, l)| l.nearest_stay.map(ms))
        .collect();
    println!(
        "   from the crash that lost a store to the nearest stay of a deposed leader of its range, \
         ms: least {:.1}, p1 {:.1}, p10 {:.1}, median {:.1}; none in the run: {}",
        quantile(&mut near, 0.0),
        quantile(&mut near, 0.01),
        quantile(&mut near, 0.1),
        quantile(&mut near, 0.5),
        losses.len() - near.len()
    );
    println!(
        "   stores lost within a stay: {}",
        near.iter().filter(|&&n| n == 0.0).count()
    );
    println!(
        "   stores that sat refused while two others both led the range: {}; linked with the \
         deposed leader for a time of it: {}; with both at once: {}",
        losses
            .iter()
            .filter(|(_, l)| l.between_two > Duration::ZERO)
            .count(),
        losses
            .iter()
            .filter(|(_, l)| l.linked_with_the_deposed > Duration::ZERO)
            .count(),
        losses
            .iter()
            .filter(|(_, l)| l.linked_with_both > Duration::ZERO)
            .count()
    );
    let outvoted: Vec<_> = losses
        .iter()
        .filter(|(_, l)| l.outvoted.is_some())
        .collect();
    println!(
        "   stores lost that had voted in a term above that of a leader still in office: {} {:?}",
        outvoted.len(),
        outvoted
            .iter()
            .take(6)
            .map(|(seed, l)| format!("seed {seed}: {l:?}"))
            .collect::<Vec<_>>()
    );
    let below: Vec<_> = losses
        .iter()
        .filter(|(_, l)| l.reseeded.is_some_and(|(_, term)| term < l.voted))
        .collect();
    println!(
        "   replicas re-seeded in a term below one that the lost store had voted in: {} {:?}",
        below.len(),
        below
            .iter()
            .take(6)
            .map(|(seed, l)| format!("seed {seed}: {l:?}"))
            .collect::<Vec<_>>()
    );
}

/// What the raft sweep of today reaches, on one group.
#[test]
fn what_the_one_group_sweep_reaches() {
    let runs = sweep(seeds(), |seed| {
        let report = raft::run(seed, Variant::Correct);
        (seed, deposed::exposure(&report.records, raft::SERVERS))
    });
    show("the raft sweep on one group", &runs);
}

/// The same arms on the node.
#[test]
fn what_the_node_sweep_reaches() {
    let runs = sweep(seeds(), |seed| {
        let report = raft::run_on_the_node(
            seed,
            Variant::Correct,
            NodeVariants::correct(),
            RangeVariants::correct(),
        );
        (seed, deposed::exposure(&report.records, raft::SERVERS))
    });
    show("the raft sweep's arms on the node", &runs);
}

/// The sharded sweep.
#[test]
fn what_the_sharded_sweep_reaches() {
    let runs = sweep(seeds(), |seed| {
        let report = shard::run(seed);
        (seed, deposed::exposure(&report.checked.records, 5))
    });
    show("the sharded sweep", &runs);
}
