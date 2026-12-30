//! A node that comes back on another disk than its own (`ananke_sim::disks`; RAFT.md §3; ananke#43).
//!
//! The node of today cannot tell an empty disk from a new node's. One of the three founding nodes founds
//! again, and one beyond them keeps a placeholder of the range that it held. Either votes as if it had
//! never voted, and an acknowledged write can be lost. These tests demand that fault, found by the checks
//! that every sweep asks: the clients' history and the elections. A write counts as lost where no order of
//! the operations explains the clients' answers. Beside it the same node, on the same seeds, comes back on
//! its own disk, and every check holds.
// D-305

use ananke_shard::identity::Variant;
use ananke_sim::disks::{self, Finds, Knows, Report, Stands};
use ananke_sim::{lin, seeds, sweep};

/// What one seed of the fault shows.
struct Seen {
    seed: u64,
    /// How many ranges elected a leader on the word of the node that came back.
    elected: usize,
    lost_write: Option<String>,
    two_leaders: Option<String>,
}

/// Runs the tier's seeds for a node that `stands` there and `finds` that disk, and prints how many of them
/// had an election after the loss. None of the others can show anything, so a family without one fails.
/// That is also how it ends once a node on an empty disk stays silent, which mends #43.
fn family<T: Send>(
    stands: Stands,
    finds: Finds,
    look: impl Fn(Report) -> T + Sync + Send,
) -> Vec<T> {
    let what = format!("{stands:?}, {finds:?}");
    let runs = sweep(seeds(), |seed| {
        let report = disks::run(seed, stands, finds);
        (!report.elected().is_empty(), look(report))
    });
    let elected = runs.iter().filter(|(elected, _)| *elected).count();
    println!(
        "{what}: an election after the loss on {elected} of {} seeds",
        runs.len()
    );
    assert!(
        elected > 0,
        "{what}: no seed had an election after the loss. If a node now stays silent on an empty disk, that \
         is the mend of #43, and this test is to be turned round: demand the silence"
    );
    runs.into_iter().map(|(_, seen)| seen).collect()
}

/// The node comes back on an empty disk. Demands of the tier's seeds that the clients' history names an
/// acknowledged write that is gone, and the check of the elections two leaders in one term.
fn forgets(stands: Stands) {
    let seen = family(stands, Finds::Nothing, |report| Seen {
        seed: report.checked.seed,
        elected: report.elected().len(),
        lost_write: report.lost_write(),
        two_leaders: report.two_leaders(),
    });
    let found = |what: &str, of: fn(&Seen) -> Option<&String>| {
        let failed: Vec<&Seen> = seen.iter().filter(|seen| of(seen).is_some()).collect();
        let first: Vec<u64> = failed.iter().take(12).map(|seen| seen.seed).collect();
        let says = failed.first().and_then(|seen| of(seen));
        println!(
            "{what} on {} of {} seeds, first {first:?}: {}",
            failed.len(),
            seen.len(),
            says.map_or("", |says| says.get(..600).unwrap_or(says))
        );
        failed.len()
    };
    let lost = found("a lost write", |seen| seen.lost_write.as_ref());
    let twice = found("two leaders", |seen| seen.two_leaders.as_ref());
    let ranges: usize = seen.iter().map(|seen| seen.elected).sum();
    println!("{ranges} ranges elected a leader after the loss");
    assert!(lost > 0, "no seed lost an acknowledged write");
    assert!(twice > 0, "no seed had two leaders in one term");
}

/// The control: the same runs, and the node finds its own disk. It knows its vote and its log, and
/// every check of the sweep holds.
fn remembers(stands: Stands) {
    let checked = family(stands, Finds::ItsOwn, |report| report.check());
    ananke_sim::verdict(&checked).unwrap_or_else(|why| panic!("{why}"));
}

/// One of the three founding nodes comes back on an empty disk, and founds again.
#[test]
fn a_node_of_the_three_that_founds_again_on_an_empty_disk_loses_acknowledged_writes() {
    forgets(Stands::AmongTheThree);
}

#[test]
fn a_node_of_the_three_on_its_own_disk_keeps_every_write_and_its_vote() {
    remembers(Stands::AmongTheThree);
}

/// Node 4 comes back on an empty disk, and its placeholder of the range that it held votes.
#[test]
fn a_node_beyond_the_three_that_votes_on_an_empty_disk_loses_acknowledged_writes() {
    forgets(Stands::Beyond);
}

#[test]
fn a_node_beyond_the_three_on_its_own_disk_keeps_every_write_and_its_vote() {
    remembers(Stands::Beyond);
}

/// The same runs with nodes that know who they are (ananke#43). On its own disk the node votes, and every
/// check holds. On an empty one it waits: it takes no step in any range, no range elects on its word, and
/// every check holds. Today's node loses an acknowledged write on some of the same seeds, and one whose rules
/// take a blank disk for a new node's founds again.
// D-309
fn waits(stands: Stands) {
    /// The most runs of today's node and of the broken one, at any tier. The right one has a run on every
    /// seed.
    const BROKEN: u64 = 200;
    let (right, broken) = (Variant::Correct, Variant::BlankFounds);
    let of = |seed, finds, rules| disks::run_as(seed, stands, finds, Knows::Itself(rules));
    let runs = sweep(seeds(), |seed| {
        let own = of(seed, Finds::ItsOwn, right);
        let blank = of(seed, Finds::Nothing, right);
        let wrong = own
            .check()
            .err()
            .map(|why| format!("on its own disk: {why}"));
        let wrong = wrong.or_else(|| blank.silent().and_then(|()| blank.check()).err());
        (wrong, own.elected().len(), blank.elected().len())
    });
    let beside = sweep(seeds().min(BROKEN), |seed| {
        let today = disks::run(seed, stands, Finds::Nothing).lost_write();
        let founds = of(seed, Finds::Nothing, broken).silent().err();
        (today.is_some(), founds)
    });
    let wrong: Vec<&String> = runs.iter().filter_map(|run| run.0.as_ref()).collect();
    let (own, blank) = runs
        .iter()
        .fold((0, 0), |sum, run| (sum.0 + run.1, sum.1 + run.2));
    let today = beside.iter().filter(|run| run.0).count();
    let founds: Vec<&String> = beside.iter().filter_map(|run| run.1.as_ref()).collect();
    println!(
        "{stands:?}: {} seeds, {} wrong; ranges with an election after the loss: {own} on its own disk, \
         {blank} on an empty one; of {}, today's node loses a write on {today}; {broken:?} caught on {}: {:?}",
        runs.len(),
        wrong.len(),
        beside.len(),
        founds.len(),
        founds.first().map(|why| why.get(..200).unwrap_or(why))
    );
    assert!(
        wrong.is_empty(),
        "{stands:?}: {} seeds, first {}",
        wrong.len(),
        wrong[0]
    );
    assert!(
        own > 0,
        "{stands:?}: no seed had an election after the loss on its own disk"
    );
    assert_eq!(
        blank, 0,
        "{stands:?}: ranges elected on the word of an empty disk"
    );
    assert!(
        today > 0,
        "{stands:?}: today's node lost no write on these seeds"
    );
    assert_eq!(
        founds.len(),
        beside.len(),
        "{broken:?} is caught on every seed"
    );
}

#[test]
fn a_node_of_the_three_that_knows_who_it_is_waits_on_an_empty_disk() {
    waits(Stands::AmongTheThree);
}

#[test]
fn a_node_beyond_the_three_that_knows_who_it_is_waits_on_an_empty_disk() {
    waits(Stands::Beyond);
}

/// Two seeds of each place, by name. On the first the node helps two leaders into one term: it votes twice
/// there, or it led the term itself. On the second no term has two leaders. On each of the four a client was
/// told of a write that no later reader sees. For that the first one beyond the three is seed 3: on 0, 1 and
/// 2 two servers lead a term, and no client was told of a write that is gone.
#[test]
fn the_named_seeds_lose_a_write_with_two_leaders_in_a_term_and_without() {
    let one_term = |a, b, range| {
        Some(format!(
            "election safety: servers {a} and {b} both led term 2 of group {range}"
        ))
    };
    let named = [
        (Stands::AmongTheThree, 0, one_term(3, 2, 2)),
        (Stands::AmongTheThree, 11, None),
        (Stands::Beyond, 3, one_term(4, 1, 3)),
        (Stands::Beyond, 5, None),
    ];
    for (stands, seed, two_leaders) in named {
        let report = disks::run(seed, stands, Finds::Nothing);
        assert_eq!(report.two_leaders(), two_leaders, "{stands:?}, seed {seed}");
        assert!(
            report.lost_write().is_some(),
            "{stands:?}, seed {seed}: every write is there"
        );
    }
}

/// Two servers lead one term here, and by the sweep's reading of the history a write is lost. That reading
/// closes an operation without an answer at the apply of its entry, and here the entry is another one's
/// ([`Report::lost_write`]). No client was told of a loss, so the seed does not count as one.
#[test]
fn a_loss_that_no_client_was_told_of_does_not_count() {
    let report = disks::run(0, Stands::Beyond, Finds::Nothing);
    assert!(report.two_leaders().is_some(), "each term has one leader");
    let claimed = lin::check(&report.checked.history);
    claimed.expect_err("the sweep's reading claims no loss either: name another seed");
    assert_eq!(report.lost_write(), None, "counted as a lost write");
}

/// A copy of a node's disk can be put back after the node went on: it starts from what it held when the
/// copy was taken. What follows of that is not asked here.
#[test]
fn a_node_starts_from_an_older_copy_of_its_disk() {
    let starts = sweep(seeds().min(100), |seed| {
        let report = disks::run(seed, Stands::AmongTheThree, Finds::AnOlderCopy);
        (seed, report.recovered(), report.held())
    });
    for (seed, recovered, held) in starts {
        let [.., copied, again] = recovered[..] else {
            panic!("seed {seed}: the node recovered its range at {recovered:?} alone");
        };
        assert_eq!(
            copied, again,
            "seed {seed}: the last entry at the copy and at the last start"
        );
        assert!(
            held > again,
            "seed {seed}: the node held {held} when it lost its power"
        );
    }
}
