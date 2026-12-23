//! `sim/returning.rs` at every tier (#346, D-211): a server that leaves its group and comes back
//! to it, on Raft's cores alone.
//!
//! Each schedule runs with D-211's rules and with one of them taken away. The random walks and
//! the claim of #346 take away the generation: the node takes any checkpoint. The leader that
//! stood still takes away the round: its lease may say that a node is out. Check 23 reads the
//! same traces (SHARD.md §8), and has to name the cause wherever one of Raft's checks breaks.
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

/// The walks of this tier under `rules`, each with its seed.
fn walks(rules: Rules) -> (Counted, Vec<(u64, Ended)>) {
    let ended = sweep(seeds(), |seed| {
        let of_this_seed = seed * WALKS..(seed + 1) * WALKS;
        let walked = of_this_seed.map(|walk| (walk, returning::walk(walk, rules)));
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

/// No walk of D-211's rules breaks one of Raft's checks or check 23, and every healed group comes
/// back but the ones of #349.
#[test]
fn a_server_that_comes_back_breaks_nothing_on_random_schedules() {
    let (counted, ended) = walks(Rules::CORRECT);
    println!(
        "returning: {} walks of {} draws under D-211's rules: {counted:?}",
        ended.len(),
        returning::STEPS
    );
    for (seed, walk) in &ended {
        assert_eq!(walk.broken, None, "walk {seed}");
        assert_eq!(walk.returned_wrongly, None, "walk {seed}");
        assert_eq!(
            walk.stuck, None,
            "walk {seed}: the group does not come back"
        );
    }
    // What the walks are for: servers come back, after a removal that an old checkpoint is below.
    assert!(counted.returned > 0 && counted.refused > 0, "{counted:?}");
    assert!(counted.between > 0 && counted.healed > 0, "{counted:?}");
    assert_eq!(counted.older, 0, "{counted:?}");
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

/// The walks as they were before D-213, and with it but without its second question. A trial:
/// it needs one test at a time.
#[test]
fn z_the_walks_without_the_rule() {
    use std::sync::atomic::Ordering;
    for (at, what) in [(1, "before D-213"), (2, "without its second question")] {
        returning::LEFT_OUT.store(at, Ordering::Relaxed);
        let (counted, ended) = walks(Rules::CORRECT);
        let broken = ended.iter().filter(|(_, walk)| walk.broken.is_some()).count();
        let stuck = ended.iter().filter(|(_, walk)| walk.stuck.is_some()).count();
        println!(
            "returning, {what}: {} walks, {broken} broke a check, {stuck} did not come back for \
             another reason than #349: {counted:?}",
            ended.len()
        );
    }
    returning::LEFT_OUT.store(0, Ordering::Relaxed);
}
