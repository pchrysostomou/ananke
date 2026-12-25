//! `sim/returning.rs` at every tier (#346, D-211): a server that leaves its group and comes back
//! to it, on Raft's cores alone.
//!
//! Each schedule runs with D-211's rules and with one of them taken away. The random walks and
//! the claim of #346 take away the generation: the node takes any checkpoint. The leader that
//! stood still takes away the round: its lease may say that a node is out. Check 23 reads the
//! same traces (SHARD.md §8), and has to name the cause wherever one of Raft's checks breaks.
//!
//! Every schedule asks check 13 as well (D-216): a leader names a new voter only once a store of
//! that server has taken its log since the change began. Servers that leave, lose their replica
//! and come back are what the check is for. Two more tests are for it. In one, leaders stand still
//! on a learner's answer and name it long after they were deposed. In the other the leader is the
//! one from before D-196, whom an answer from before the change satisfies.
//!
//! The walks whose leaders stand still leave out the check's strict question, which a correct one
//! can fail. `sim/returning.rs` says how. It has the test of a walk that does, and one that the
//! other walks ask the question.
//!
//! The walks count for the tier: [`WALKS`] of them for each seed. The directed schedules have one
//! outcome that a seed moves by a few entries and timers, so they run the same seeds at every
//! tier.
// D-211

use std::collections::BTreeMap;

use ananke_sim::returning::{self, Claim, Claimed, Counted, Ended, Ending, Rules};
use ananke_sim::{seeds, sweep};

/// The random walks for each seed of the tier.
const WALKS: u64 = 10;
/// The seeds of each directed schedule.
const DIRECTED: u64 = 200;

/// D-211's rules without the first of them: a node takes any checkpoint.
const ANY_CHECKPOINT: Rules = Rules {
    generation: false,
    ..Rules::CORRECT
};
/// D-211's rules without the round: a leader's lease may say that a node is out.
const BY_LEASE: Rules = Rules {
    by_lease: true,
    ..Rules::CORRECT
};

/// D-211's rules, and a leader from before D-196: the first round of a new voter runs to the entry
/// before the change's no-op, which the server may have held before.
// D-216
const BEFORE_THE_NOOP: Rules = Rules {
    noop: false,
    ..Rules::CORRECT
};

/// The walks of this tier under `rules`, each with its seed.
fn walks(rules: Rules) -> (Counted, Vec<(u64, Ended)>) {
    walks_of(|walk| returning::walk(walk, rules))
}

/// [`WALKS`] of `walk` for each seed of this tier, each with its own seed.
fn walks_of(walk: impl Fn(u64) -> Ended + Sync + Send) -> (Counted, Vec<(u64, Ended)>) {
    let ended = sweep(seeds(), |seed| {
        let of_this_seed = seed * WALKS..(seed + 1) * WALKS;
        let walked = of_this_seed.map(|at| (at, walk(at)));
        walked.collect::<Vec<_>>()
    });
    let ended: Vec<(u64, Ended)> = ended.into_iter().flatten().collect();
    let mut counted = Counted::default();
    for (_, walk) in &ended {
        counted.add(walk.counted);
    }
    (counted, ended)
}

/// How many of these texts begin with each word before a colon: which check broke, and how often.
fn kinds<'a>(broken: impl Iterator<Item = &'a String>) -> BTreeMap<&'a str, usize> {
    let mut kinds = BTreeMap::new();
    for why in broken {
        *kinds
            .entry(why.split(':').next().unwrap_or_default())
            .or_default() += 1;
    }
    kinds
}

/// No walk of D-211's rules breaks one of Raft's checks, check 13 with them, or check 23, and
/// every healed group comes back.
#[test]
fn a_server_that_comes_back_breaks_nothing_on_random_schedules() {
    let (counted, ended) = walks(Rules::CORRECT);
    println!(
        "returning: {} walks of {} draws under D-211's rules: {counted:?}",
        ended.len(),
        returning::STEPS
    );
    println!("returning: under D-211's rules, {}", counted.judged);
    break_nothing(&ended);
    // What the walks are for: servers come back, after a removal that an old checkpoint is below.
    assert!(counted.returned > 0 && counted.refused > 0, "{counted:?}");
    assert!(counted.between > 0 && counted.healed > 0, "{counted:?}");
    assert_eq!(counted.older, 0, "{counted:?}");
    // D-216: and leaders take them on, so check 13 had their logs to compare. No leader is made to
    // stand still here, since the walks where one is leave out the check's strict question.
    assert!(counted.judged.voters > 0, "{counted:?}");
    assert_eq!(counted.stood_still, 0, "{counted:?}");
}

/// No walk of `ended` breaks a check, and every group that was healed came back.
#[track_caller]
fn break_nothing(ended: &[(u64, Ended)]) {
    for (seed, walk) in ended {
        assert_eq!(walk.broken, None, "walk {seed}");
        assert_eq!(walk.returned_wrongly, None, "walk {seed}");
        assert_eq!(
            walk.stuck, None,
            "walk {seed}: the group does not come back"
        );
    }
}

/// Leaders that stand still are right too. Each does so with a true answer of a learner on its way,
/// and hears it when it goes on. By then the others may have elected the next leader. The learner
/// may be at that one's term, or its node may have deleted the replica and made another one. The
/// joint entry rests on the answer all the same, so no check fails, and check 13 is the one that
/// could. Its strict question does fail such a walk now and then, and is left out here.
///
/// A leader stands still in about one walk of seven. A voter that has gone on to a later term by the
/// time it is named is in one of 900, so a tier under 1 000 seeds may see none.
// D-216
#[test]
fn leaders_that_stand_still_break_nothing_on_random_schedules() {
    let (counted, ended) =
        walks_of(|walk| returning::walk_with_leaders_that_stand_still(walk, Rules::CORRECT));
    println!(
        "returning: {} walks whose leaders stand still, under D-211's rules: {counted:?}",
        ended.len()
    );
    println!(
        "returning: where leaders stand still, {}, in {} walks",
        counted.judged,
        ended
            .iter()
            .filter(|(_, walk)| walk.counted.judged.gone_on > 0)
            .count()
    );
    break_nothing(&ended);
    assert!(counted.stood_still > 0, "{counted:?}");
    assert!(counted.judged.voters > 0, "{counted:?}");
    if seeds() >= 1000 {
        assert!(counted.judged.gone_on > 0, "{counted:?}");
    }
}

/// The leader from before D-196 names a server on an answer that a store sent before the change
/// began. The store may be gone since, and the leader then has a voter with an empty log. Check 13
/// names that joint entry, and no other check fails: the walks find no harm that it did.
///
/// In every second walk the leaders stand still. Of 100 000 walks 34 fail where they do not, and 13
/// where they do. The nightly's 10 000 seeds are 100 000 walks here, and 26 of them fail. That is
/// one seed of about 400, so a thousand may find none. Every tier prints what it finds.
// D-216
#[test]
fn a_leader_from_before_the_noop_is_caught_by_check_13_on_random_schedules() {
    let stands_still = |walk: u64| !walk.is_multiple_of(2);
    let (counted, ended) = walks_of(|walk| {
        if stands_still(walk) {
            returning::walk_with_leaders_that_stand_still(walk, BEFORE_THE_NOOP)
        } else {
            returning::walk(walk, BEFORE_THE_NOOP)
        }
    });
    let (still, steady): (Vec<u64>, Vec<u64>) = ended
        .iter()
        .filter(|(_, walk)| walk.broken.is_some())
        .map(|(seed, _)| *seed)
        .partition(|seed| stands_still(*seed));
    println!(
        "returning: {} walks of a leader from before D-196: check 13 fails {}, walks {steady:?}, \
         and {} of the half whose leaders stand still, walks {still:?}; {counted:?}",
        ended.len(),
        steady.len(),
        still.len(),
    );
    for (seed, walk) in &ended {
        let by_13 = |why: &String| why.starts_with("incoming voters: ");
        assert!(
            walk.broken.as_ref().is_none_or(by_13),
            "walk {seed}: {:?}",
            walk.broken
        );
        assert_eq!(walk.returned_wrongly, None, "walk {seed}");
    }
    assert!(counted.stood_still > 0, "{counted:?}");
    assert!(counted.judged.voters > 0, "{counted:?}");
    if seeds() >= 10_000 {
        assert!(steady.len() + still.len() > 0, "check 13 caught no walk");
    }
}

/// Without the generation a node comes back below its removal in most walks, and check 23 names
/// every one of them. In about one walk of 700 that costs the group a committed entry or gives a
/// term two leaders. A tier under 1 000 seeds may see none.
#[test]
fn a_server_that_takes_any_checkpoint_breaks_the_group_on_random_schedules() {
    let (counted, ended) = walks(ANY_CHECKPOINT);
    let named = |(_, walk): &&(u64, Ended)| walk.returned_wrongly.is_some();
    let broken: Vec<&(u64, Ended)> = ended.iter().filter(|(_, w)| w.broken.is_some()).collect();
    println!(
        "returning: {} walks with any checkpoint let in: check 23 names {}, and {} broke one of \
         Raft's checks ({:.2} %), {:?}, at walks {:?}; {counted:?}",
        ended.len(),
        ended.iter().filter(named).count(),
        broken.len(),
        broken.len() as f64 * 100.0 / ended.len() as f64,
        kinds(broken.iter().filter_map(|(_, walk)| walk.broken.as_ref())),
        broken
            .iter()
            .map(|(seed, _)| seed)
            .take(20)
            .collect::<Vec<_>>(),
    );
    for walk in &broken {
        assert!(named(walk), "walk {}: {:?}", walk.0, walk.1.broken);
    }
    assert!(counted.older > 0, "{counted:?}");
    if seeds() >= 1000 {
        assert!(!broken.is_empty(), "no walk broke anything");
    }
}

/// The directed schedule `run` over its seeds: what the ones that reached it came to. The rest
/// say where the draw went another way.
fn reached(
    what: &str,
    run: impl Fn(u64) -> Result<Claimed, &'static str> + Sync + Send,
) -> Vec<(u64, Claimed)> {
    let mut elsewhere: BTreeMap<&str, usize> = BTreeMap::new();
    let mut found = Vec::new();
    for (seed, ran) in (0..).zip(sweep(DIRECTED, run)) {
        match ran {
            Ok(claimed) => found.push((seed, claimed)),
            Err(why) => *elsewhere.entry(why).or_default() += 1,
        }
    }
    println!(
        "returning: {what}: {} of {DIRECTED} seeds reach it, and a server without a committed \
         entry led on {}; elsewhere {elsewhere:?}",
        found.len(),
        found
            .iter()
            .filter(|(_, claimed)| claimed.led_without)
            .count(),
    );
    assert!(found.len() as u64 >= DIRECTED / 5, "{what}: {elsewhere:?}");
    found
}

/// On how many of `found` a server without a committed entry led. Raft's own check says so on
/// each.
#[track_caller]
fn lost(what: &str, found: &[(u64, Claimed)]) -> usize {
    let mut lost = 0;
    for (seed, claimed) in found.iter().filter(|(_, claimed)| claimed.led_without) {
        let broken = claimed.ended.broken.as_deref().unwrap_or_default();
        assert!(
            broken.starts_with("leader completeness:"),
            "{what}, seed {seed}: {broken}"
        );
        lost += 1;
    }
    lost
}

/// None of them did, no check broke, and the healed group came back.
#[track_caller]
fn all_well(what: &str, found: &[(u64, Claimed)]) {
    for (seed, claimed) in found {
        let ended = &claimed.ended;
        let ill = (&ended.broken, &ended.returned_wrongly, &ended.stuck);
        assert!(!claimed.led_without, "{what}, seed {seed}: {ended:?}");
        assert_eq!(ill, (&None, &None, &None), "{what}, seed {seed}");
    }
}

/// The claim of #346, on every way back and with both ends. A node that takes any checkpoint is a
/// voter of the old configuration again. With the one other server that never heard of the move
/// it is a majority there. Cut off from the others, the two always lead without the committed
/// joint entry. Where only the leader stops they do it on most seeds: the server that the move
/// brought in has the entry, and can win the election first.
///
/// A node that asks its mark refuses the checkpoint. It comes back on the next one its leader
/// takes, or not at all where nobody added it.
#[test]
fn a_server_made_again_from_before_its_removal_revives_the_old_configuration() {
    for claim in [Claim::AddedBack, Claim::TakenInTheMove, Claim::Late] {
        for ending in [Ending::Cut, Ending::Crash] {
            let runs = |rules| {
                let what = format!("{claim:?}, {ending:?}, {rules:?}");
                let found = reached(&what, |seed| returning::claimed(seed, rules, claim, ending));
                assert!(found.iter().all(|(_, claimed)| claimed.deleted), "{what}");
                (what, found)
            };
            let (what, found) = runs(ANY_CHECKPOINT);
            let lost = lost(&what, &found);
            match ending {
                Ending::Crash => assert!(lost * 2 >= found.len(), "{what}: {lost}"),
                _ => assert_eq!(lost, found.len(), "{what}"),
            }
            for (seed, claimed) in &found {
                let named = claimed
                    .ended
                    .returned_wrongly
                    .as_deref()
                    .unwrap_or_default();
                assert!(
                    named.starts_with("return after removal: node 3 made a replica")
                        && named.contains("at generation 1")
                        && named.ends_with("it had left the range at generation 2"),
                    "{what}, seed {seed}: {named}"
                );
            }
            let (what, found) = runs(Rules::CORRECT);
            all_well(&what, &found);
        }
    }
}

/// The two controls of the claim. The harm needs a server that deleted what it had acknowledged
/// and is cut off before its leader's log is there again. A server that kept its replica holds
/// the entry, and so does one that was fed before the cut, though any checkpoint made it.
#[test]
fn a_server_that_holds_the_entry_revives_nothing() {
    for ending in [Ending::Kept, Ending::Fed] {
        let what = format!("{ending:?}, {ANY_CHECKPOINT:?}");
        let run = |seed| returning::claimed(seed, ANY_CHECKPOINT, Claim::AddedBack, ending);
        for (seed, claimed) in reached(&what, run) {
            let ended = &claimed.ended;
            assert!(!claimed.led_without, "{what}, seed {seed}");
            assert_eq!(
                (&ended.broken, &ended.stuck),
                (&None, &None),
                "{what}, seed {seed}"
            );
            // Check 23 names the cause and not the harm.
            let named = ended.returned_wrongly.is_some();
            assert_eq!(named, ending == Ending::Fed, "{what}, seed {seed}");
        }
    }
}

/// A leader that stood still tells a voter that it is out, where its lease may say it. The voter
/// deletes what it had acknowledged, is made again from a checkpoint of the very generation that
/// it was told, and a server without the committed entry leads. The mark does not see it, since
/// nothing here is from before the answer. A round asks the others, and they are in a later term.
#[test]
fn a_lease_that_outlived_its_leader_takes_a_voters_entries() {
    let runs = |rules| {
        let what = format!("a leader stood still, {rules:?}");
        let found = reached(&what, |seed| returning::suspended(seed, rules));
        (what, found)
    };
    let (what, found) = runs(BY_LEASE);
    assert_eq!(lost(&what, &found), found.len(), "{what}");
    for (seed, claimed) in &found {
        let named = claimed
            .ended
            .returned_wrongly
            .as_deref()
            .unwrap_or_default();
        assert!(claimed.deleted, "{what}, seed {seed}");
        assert!(
            named.ends_with("on an answer that its leader gave by its lease"),
            "{what}, seed {seed}: {named}"
        );
    }
    let (what, found) = runs(Rules::CORRECT);
    all_well(&what, &found);
    assert!(found.iter().all(|(_, claimed)| !claimed.deleted), "{what}");
}

/// Trial only.
#[test]
fn revs2_mutations_of_the_tier() {
    use ananke_raft::revs2::PLANT;
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::atomic::Ordering::SeqCst;
    for plant in [0, 101, 102, 103, 104, 105, 106, 107, 108, 111, 113, 115] {
        PLANT.store(plant, SeqCst);
        let tests: [(&str, fn()); 7] = [
            (
                "a_server_that_comes_back_breaks_nothing_on_random_schedules",
                a_server_that_comes_back_breaks_nothing_on_random_schedules,
            ),
            (
                "leaders_that_stand_still_break_nothing_on_random_schedules",
                leaders_that_stand_still_break_nothing_on_random_schedules,
            ),
            (
                "a_leader_from_before_the_noop_is_caught_by_check_13_on_random_schedules",
                a_leader_from_before_the_noop_is_caught_by_check_13_on_random_schedules,
            ),
            (
                "a_server_that_takes_any_checkpoint_breaks_the_group_on_random_schedules",
                a_server_that_takes_any_checkpoint_breaks_the_group_on_random_schedules,
            ),
            (
                "a_server_made_again_from_before_its_removal_revives_the_old_configuration",
                a_server_made_again_from_before_its_removal_revives_the_old_configuration,
            ),
            (
                "a_server_that_holds_the_entry_revives_nothing",
                a_server_that_holds_the_entry_revives_nothing,
            ),
            (
                "a_lease_that_outlived_its_leader_takes_a_voters_entries",
                a_lease_that_outlived_its_leader_takes_a_voters_entries,
            ),
        ];
        for (name, test) in tests {
            let said = catch_unwind(AssertUnwindSafe(test)).err().map(|why| {
                let text = why.downcast_ref::<String>().cloned();
                let text = text.or_else(|| why.downcast_ref::<&str>().map(|one| (*one).to_owned()));
                text.unwrap_or_default().replace('\n', " ")
            });
            match said {
                None => println!("\nM|{plant}|{name}|passes"),
                Some(why) => println!(
                    "\nM|{plant}|{name}|FAILS|{}",
                    why.chars().take(230).collect::<String>()
                ),
            }
        }
    }
    PLANT.store(0, SeqCst);
}
