//! A node of the program that builds a new engine, and another that goes away for good (`ananke_sim::own::again`).
// D-316

use std::collections::BTreeMap;

use ananke_shard::identity::Variant;
use ananke_shard::range_variant::RangeVariant;
use ananke_shard::variant::NodeVariant;
use ananke_sim::own::again::resized::made_after::{self, Course as Made};
use ananke_sim::own::again::resized::settled::{self, Report as Settled, Stood};
use ananke_sim::own::again::resized::{self, Course};
use ananke_sim::own::again::{Report, run};
use ananke_sim::{seeds, sweep, write_trace};

/// The runs of nodes that go by `rules`, each with what its check says.
fn runs(name: &str, rules: Variant) -> Vec<(Report, Result<(), String>)> {
    let runs = sweep(seeds(), |seed| {
        let mut report = run(seed, rules);
        let checked = report.check();
        if checked.is_err() && rules == Variant::Correct {
            write_trace(&format!("again-{seed}"), &report.jsonl());
        }
        report.records = Vec::new();
        (report, checked)
    });
    for (report, _) in &runs {
        println!("{name}: {}", report.figures());
    }
    runs
}

/// The two that stayed go on. On a third of the seeds at least the vote of the rebuilt store elected the other one, and on
/// a third at least it led itself.
///
/// The third is chosen by a run of 1,000 seeds, where it elected on 709 and led on 733. By such shares 20 seeds that are
/// drawn come to less than a third in 2 of 10,000 cases, and 100 seeds in none that counts.
#[test]
fn a_store_that_was_built_after_a_loss_elects_and_leads_once_another_node_is_gone() {
    let runs = runs("right", Variant::Correct);
    let on = |came: fn(&Report) -> usize| runs.iter().filter(|(run, _)| came(run) > 0).count();
    let (elected, led) = (on(|run| run.elected), on(|run| run.led));
    let seeds = runs.len();
    println!("right: of {seeds} seeds it elected the other one on {elected} and led on {led}");
    let wrong: Vec<&String> = runs
        .iter()
        .filter_map(|(_, is)| is.as_ref().err())
        .collect();
    assert!(
        wrong.is_empty(),
        "{} seeds, the first: {}",
        wrong.len(),
        wrong[0]
    );
    assert!(
        3 * elected >= seeds && 3 * led >= seeds,
        "of {seeds} seeds it elected on {elected} and led on {led}"
    );
}

/// Where such a store never votes, nobody can elect a leader of the user range any more (ananke#457).
#[test]
fn a_rebuilt_store_that_never_votes_leaves_the_user_range_without_a_leader_for_good() {
    for (_, checked) in runs("silent", Variant::RebuiltStaysSilent) {
        let why = checked.expect_err("a rebuilt store that never votes was not missed");
        assert!(why.starts_with("the two that stayed do not go on"), "{why}");
    }
}

/// A run of nodes whose ranges are split and merged, with what its check says.
type Resized = (resized::Report, Result<(), String>);

/// The runs of `course` on the first `seeds` seeds, on nodes with `bug`, each with what its check says.
fn resized(name: &str, seeds: u64, course: Course, bug: Option<NodeVariant>) -> Vec<Resized> {
    let runs = sweep(seeds, |seed| {
        let mut report = resized::run(seed, course, bug);
        let checked = report.check();
        if checked.is_err() && bug.is_none() {
            write_trace(&format!("{name}-{seed}"), &report.jsonl());
        }
        report.records = Vec::new();
        (report, checked)
    });
    for (report, checked) in &runs {
        println!("{name}: {}", report.figures());
        if let Err(why) = checked {
            println!("{name}, wrong: {why}");
        }
    }
    println!("{name}, times and seeds: {:?}", reached(&runs));
    runs
}

/// How often the runs came to each thing, and on how many seeds.
fn reached(runs: &[Resized]) -> BTreeMap<&'static str, (usize, usize)> {
    let mut reached = BTreeMap::<_, (usize, usize)>::new();
    for (what, times) in runs.iter().flat_map(|(run, _)| run.reached()) {
        let of = reached.entry(what).or_default();
        *of = (of.0 + times, of.1 + usize::from(times > 0));
    }
    reached
}

/// What the runs of a course have to come to: how often for a hundred seeds, and on how many of them.
///
/// The three beginnings go by the seed's number. Each other floor is at most half of what 1,000 seeds came to (run
/// 53017549772), but for the seeds on which a rebuilt store led: 50 of a hundred, where half is 49.8 with the splits and
/// 49.4 with the merges. Each is so low that a hundred seeds that are drawn miss it in fewer than one of 10,000 cases.
type Floors = [(&'static str, usize, usize)];

/// The right halves are on the rebuilt nodes. Before the word means that the parent's store had none yet, and an older
/// entry is one from before the word that applied after it. Both have a mark, and one behind the word has none.
const SPLITS: [(&str, usize, usize); 7] = [
    ("asked as the node went down", 25, 25),
    ("asked as it had the range again", 25, 25),
    ("asked once it voted", 25, 25),
    ("right halves before the word", 16, 16),
    ("right halves of an older entry", 3, 3),
    ("right halves behind the word", 17, 17),
    ("rebuilt stores led", 160, 50),
];

/// The merges are those that a rebuilt node applied. The first is asked while node 3 is rebuilt, and on some seeds it
/// applies there before the stores of both ranges have their word. The second is asked once both nodes vote again.
const MERGES: [(&str, usize, usize); 7] = [
    ("asked as the node went down", 25, 25),
    ("asked as it had the range again", 25, 25),
    ("asked once it voted", 25, 25),
    ("right halves behind the word", 50, 50),
    ("merges before a word", 5, 5),
    ("merges after both", 140, 50),
    ("rebuilt stores led", 120, 50),
];

/// How many seeds each course runs at the least. Of twenty, some come to the rarest thing on none.
const LEAST: u64 = 100;

/// How many seeds the broken way runs, in every tier. It was caught on 80 of 1,000 where it was caught least (run
/// 53013960341). By that share this many miss it in fewer than one of 100,000 cases.
const BROKEN: u64 = 150;

/// No run of `course` is wrong, and together they come to what `floors` says.
fn right(name: &str, course: Course, floors: &Floors) {
    let runs = resized(name, seeds().max(LEAST), course, None);
    let wrong: Vec<&String> = runs
        .iter()
        .filter_map(|(_, is)| is.as_ref().err())
        .collect();
    assert!(
        wrong.is_empty(),
        "{} seeds, the first: {}",
        wrong.len(),
        wrong[0]
    );
    let (reached, seeds) = (reached(&runs), runs.len());
    for (what, times, on) in floors {
        let (met, met_on) = reached[what];
        assert!(
            met * 100 >= times * seeds && met_on * 100 >= on * seeds,
            "{what}: {met} times on {met_on} of {seeds} seeds, and the floor for a hundred is {times} on {on}"
        );
    }
}

/// Two nodes are rebuilt one after the other, and the user range is split while the first one is. Once the third node is
/// gone for good, both halves go on by the votes of the two.
#[test]
fn both_halves_of_a_split_go_on_by_the_votes_of_two_rebuilt_stores() {
    right("split", Course::Split, &SPLITS);
}

/// Where a right half has no mark as soon as its parent was told, some split comes into the parent's log before the word
/// and applies after it, and the right half votes.
#[test]
fn a_right_half_that_trusts_its_parents_word_votes_too_early() {
    let trusts = Some(NodeVariant::SplitTrustsTheParentsWord);
    let runs = resized("trusts", BROKEN, Course::Split, trusts);
    let caught = |is: &Result<(), String>| {
        is.as_ref()
            .is_err_and(|why| why.starts_with("a lost store: "))
    };
    let caught = runs.iter().filter(|(_, is)| caught(is)).count();
    println!("trusts: caught on {caught} of {} seeds", runs.len());
    assert!(caught > 0, "no seed of {} has caught it", runs.len());
}

/// The same with a merge while the first node is rebuilt, and one once the stores of both were told that they vote.
#[test]
fn a_merged_range_goes_on_by_the_votes_of_two_rebuilt_stores() {
    right("merge", Course::Merge, &MERGES);
}

/// The first `seeds` runs of a rebuilt node that says in how many ranges it is not settled, on nodes that go by `rules`.
// D-320
fn settled(name: &str, seeds: u64, rules: Variant) -> Vec<Settled> {
    let runs = sweep(seeds, |seed| settled::run(seed, rules));
    for course in settled::COURSES {
        let of: Vec<_> = runs.iter().filter(|run| run.course == course).collect();
        let took: Vec<_> = of.iter().filter(|run| run.checked.is_ok()).collect();
        let most = took.iter().map(|run| run.took).max();
        println!(
            "{name}, {course:?}: {} seeds, {} right, at most {most:?}",
            of.len(),
            took.len()
        );
    }
    runs
}

/// Whenever a rebuilt node says that it is settled, it holds what the others hold, and none of its replicas waits for its
/// word. It comes to say so by itself, whatever happens meanwhile and without a client too.
#[test]
fn a_rebuilt_node_says_that_it_is_settled_only_where_it_is() {
    let runs = settled("settled", seeds().max(60), Variant::Correct);
    let wrong: Vec<_> = runs
        .iter()
        .filter_map(|run| run.checked.as_ref().err())
        .collect();
    assert!(
        wrong.is_empty(),
        "{} seeds, the first: {}",
        wrong.len(),
        wrong[0]
    );
}

/// How many of the runs say that node 3 is settled where a range is as `what` has it.
fn says_too_early<'a>(
    name: &str,
    wrong: impl Iterator<Item = &'a String>,
    of: usize,
    what: &str,
) -> usize {
    let early = |why: &&String| {
        why.contains("node 3 says that it is settled, and range") && why.contains(what)
    };
    let caught = wrong.filter(early).count();
    println!("{name}: caught on {caught} of {of} seeds");
    caught
}

/// A node that counts its own replicas alone says that it is settled while ranges have not come to it, since it does not
/// hear the one that leads them. On the same seeds one that asks waits for them.
#[test]
fn a_node_that_counts_its_own_replicas_alone_says_too_early_that_it_is_settled() {
    let away = |rules| sweep(20, |seed| settled::kept_away(seed, rules));
    all_right(away(Variant::Correct));
    let runs = away(Variant::RangeNotComeIsSettled);
    let wrong = runs.iter().filter_map(|run| run.as_ref().err());
    let caught = says_too_early("own", wrong, runs.len(), "is not there");
    assert!(caught > runs.len() / 2, "caught on {caught} seeds alone");
}

/// A node that says 0 where it does not know says so at the start on its new engine.
#[test]
fn a_node_that_takes_not_known_for_none_says_too_early_that_it_is_settled() {
    let runs = settled("unknown", 60, Variant::UnknownIsSettled);
    let wrong = runs.iter().filter_map(|run| run.checked.as_ref().err());
    let caught = says_too_early("unknown", wrong, runs.len(), "waits for its word");
    assert!(caught > runs.len() / 2, "caught on {caught} seeds alone");
}

/// What each of `runs` gives, where all of them are right.
fn all_right<T>(runs: Vec<Result<T, String>>) -> Vec<T> {
    let wrong: Vec<_> = runs.iter().filter_map(|run| run.as_ref().err()).collect();
    assert!(
        wrong.is_empty(),
        "{} seeds, the first: {}",
        wrong.len(),
        wrong[0]
    );
    runs.into_iter().flatten().collect()
}

/// A settled node that is cut off from both others knows no more once the last answer is five seconds old.
#[test]
fn a_settled_node_that_hears_nobody_does_not_know_after_five_seconds() {
    let said_for = all_right(sweep(20, settled::silent));
    let (least, most) = (said_for.iter().min(), said_for.iter().max());
    println!("silent: it went on for {least:?} to {most:?}");
}

/// An install can take the right half of a split from a node that said so far that it is settled. From its beginning the
/// node does not know.
#[test]
fn an_install_takes_back_that_a_node_is_settled() {
    let taken_back = all_right(sweep(60, settled::behind));
    let of = taken_back.len();
    let taken_back = taken_back.into_iter().filter(|taken| *taken).count();
    println!("behind: an install took it back on {taken_back} of {of} seeds");
    assert!(
        taken_back > of / 4,
        "an install came to a settled node on {taken_back} seeds alone"
    );
}

/// A machine that stood still with its clock has an old answer that it takes for a fresh one. Whoever asks its node by a
/// new question hears a 0 only where the right half of the split has a replica there that votes. A node that gives the
/// number at hand says 0 while that range has one store in the whole cluster.
#[test]
fn a_settled_node_that_stood_still_gives_no_number_from_before_the_question() {
    let stood = |rules| sweep(40, |seed| settled::stood_still(seed, rules));
    let right = all_right(stood(Variant::Correct));
    let on = |is: fn(&Stood) -> bool| right.iter().filter(|stood| is(stood)).count();
    let (answered, number) = (on(|stood| stood.answers > 0), on(|stood| stood.numbers > 0));
    println!(
        "stood still: {} seeds split the range and threw the split away, and node 3 answered after it went on on \
         {answered}. It gave a number on {number} and a 0 on {}. The right half came to vote there on {}",
        right.len(),
        on(|stood| stood.none > 0),
        on(|stood| stood.came)
    );
    assert_eq!(answered, right.len(), "no answer after the standstill");
    assert!(number > right.len() / 2, "a number on {number} seeds alone");
    let runs = stood(Variant::NumberAtHandAnswers);
    let wrong = runs.iter().filter_map(|run| run.as_ref().err());
    let caught = says_too_early(
        "at hand",
        wrong,
        runs.len(),
        "is not there, by its answer at",
    );
    assert!(caught > runs.len() / 4, "caught on {caught} seeds alone");
}

/// A node without a client is settled by itself, and with more ranges too. The times are in the log of the run.
#[test]
fn an_idle_node_is_settled_by_itself_with_many_ranges() {
    for ranges in [1, 8, 24] {
        let took = all_right(sweep(20, |seed| settled::idle(seed, ranges)));
        let (least, most) = (took.iter().min(), took.iter().max());
        println!("idle, {ranges} user ranges: settled after {least:?} to {most:?}");
    }
}

/// The runs of a range that is made after the loss of node 3, by `course` and on nodes with `bug`, each with what its
/// check says.
fn made_after(
    name: &str,
    seeds: u64,
    course: Made,
    bug: Option<RangeVariant>,
) -> Vec<(made_after::Report, Result<(), String>)> {
    let runs = sweep(seeds, |seed| {
        let mut report = made_after::run(seed, course, bug);
        let checked = report.check();
        if checked.is_err() && bug.is_none() {
            write_trace(&format!("{name}-{seed}"), &report.jsonl());
        }
        report.records = Vec::new();
        (report, checked)
    });
    for (report, checked) in &runs {
        println!("{name}: {}", report.figures());
        if let Err(why) = checked {
            println!("{name}, wrong: {why}");
        }
    }
    runs
}

/// How many election timeouts the last step of a course may take: where the longest round trip of the run is shorter than
/// one, and where it is not.
const QUICK: u32 = 200;
const SLOW: u32 = 1_000;

/// No run of `course` is wrong. A third of them at least comes to what it is for: [`Made::Before`] did on 561 of 1,000
/// seeds (run 53171290078), and by that share a hundred seeds that are drawn miss it in fewer than one of 10,000 cases.
fn goes_on(name: &str, course: Made) {
    let runs = made_after(name, seeds().max(LEAST), course, None);
    let wrong: Vec<&String> = runs
        .iter()
        .filter_map(|(_, is)| is.as_ref().err())
        .collect();
    assert!(
        wrong.is_empty(),
        "{} of {} seeds, the first: {}",
        wrong.len(),
        runs.len(),
        wrong[0]
    );
    let came = runs.iter().filter(|(run, _)| run.came).count();
    let marked = runs.iter().filter(|(run, _)| run.marked).count();
    let quick = |run: &made_after::Report| run.came && run.most == QUICK;
    let quick = runs.iter().filter(|(run, _)| quick(run)).count();
    let anew = runs.iter().filter(|(run, _)| run.anew).count();
    println!(
        "{name}: {came} of {} seeds came to it, with a mark on {marked}; each range went on within {QUICK} election \
         timeouts on the {quick} whose round trip is shorter than one, and within {SLOW} on the other {}; node 3 went \
         down in between on {anew}",
        runs.len(),
        came - quick
    );
    let slow = runs
        .iter()
        .all(|(run, _)| [QUICK, SLOW].contains(&run.most));
    assert!(slow && 2 * quick > came, "quick on {quick} seeds");
    assert!(
        course != Made::Behind || 4 * anew >= runs.len(),
        "node 3 went down on {anew} seeds"
    );
    assert!(
        course != Made::Early || 3 * marked >= runs.len(),
        "a mark on {marked}"
    );
    assert!(3 * came >= runs.len(), "{came} seeds came to it");
}

/// The user range is split while node 3, which lost its engine once, is cut off. Then node 2 loses its own, and node 3
/// comes back.
// D-326
#[test]
fn a_range_that_was_made_after_the_first_loss_goes_on_after_the_second() {
    goes_on("made-behind", Made::Behind);
}

/// The same where node 2 is the only one that owed the meta range a word of the right half, and loses it with its engine.
/// Node 1 leads neither half, and tells of the right one because it asks for votes there in vain.
// D-326
#[test]
fn a_range_that_nobody_had_told_of_goes_on() {
    goes_on("made-untold", Made::Untold);
}

/// The nodes before that: nobody but a leader tells of a range. The right half stands still wherever the meta range was
/// told nothing in time, and that is so on most of the seeds.
// D-326
#[test]
fn a_range_without_a_leader_that_nobody_tells_of_stands_still() {
    let untold = Some(RangeVariant::LeaderlessRangeUntold);
    let runs = made_after("made-silent", BELIEVES, Made::Untold, untold);
    let wrong: Vec<&String> = runs
        .iter()
        .filter_map(|(_, is)| is.as_ref().err())
        .collect();
    println!(
        "made-silent: wrong on {} of {} seeds",
        wrong.len(),
        runs.len()
    );
    assert!(
        3 * wrong.len() >= runs.len(),
        "wrong on {} seeds",
        wrong.len()
    );
    for why in wrong {
        let still = "stands still with nodes 1, 2 and 3 alive, and 1 of them votes there";
        assert!(why.starts_with("range ") && why.contains(still), "{why}");
        assert!(why.contains("in meta: [false, false]"), "{why}");
    }
}

/// Node 2 has lost its engine too, counts again and waits for its word as the user range is split without node 3.
// D-326
#[test]
fn a_range_that_was_made_before_the_word_of_the_second_store_goes_on() {
    goes_on("made-before", Made::Before);
}

/// Node 3 hears of a right half of which it cannot tell that it was made after its loss: the left range had no word there
/// when it was cut off, or had not applied what lies before the word. It waits for a word there as before.
// D-326
#[test]
fn a_range_whose_age_nothing_shows_waits_for_its_word() {
    goes_on("made-early", Made::Early);
}

/// The nodes before D-326. The right half stands still on each seed, though node 1 has all of it. So each run goes on to
/// the end of its last step, and there are as many of them in every tier.
// D-326
#[test]
fn a_rebuilt_node_that_marks_every_new_range_leaves_a_young_one_standing_still() {
    let old = Some(RangeVariant::YoungRangeMarked);
    for course in [Made::Behind, Made::Before] {
        let runs = made_after("made-old", BELIEVES, course, old);
        for (_, checked) in runs.into_iter().filter(|(run, _)| run.came) {
            let why = checked.expect_err("a range without a leader was not missed");
            let still = "stands still with nodes 1, 2 and 3 alive, and 1 of them votes there";
            assert!(why.starts_with("range ") && why.contains(still), "{why}");
        }
    }
}

/// How many seeds a broken node runs, in every tier.
const BELIEVES: u64 = 150;

/// Nodes with `bug` have node 3 vote in a range that its lost store may have voted in, on some of the first seeds. The
/// check of such votes is asked by itself, since another one can speak first where a placeholder gave the vote.
fn votes_too_early(name: &str, bug: RangeVariant) {
    let runs = sweep(BELIEVES, |seed| {
        let report = made_after::run(seed, Made::Early, Some(bug));
        report.votes_for_no_lost_store()
    });
    let wrong: Vec<&String> = runs.iter().filter_map(|is| is.as_ref().err()).collect();
    println!("{name}: wrong on {} of {} seeds", wrong.len(), runs.len());
    assert!(!wrong.is_empty(), "no run of {name} was wrong");
    let lost = "a lost store: server 3 lost its store and then";
    for why in wrong {
        assert!(why.starts_with(lost), "{why}");
    }
}

/// The word is there, and what lies before it is not applied.
// D-326
#[test]
fn a_replica_with_its_word_alone_shows_nothing_of_a_ranges_age() {
    votes_too_early("made-word", RangeVariant::WordProvesAtOnce);
}

/// The replica that gave the span away waits for its word itself.
// D-326
#[test]
fn a_replica_with_a_mark_shows_nothing_of_a_ranges_age() {
    votes_too_early("made-marked", RangeVariant::MarkedReplicaProves);
}
