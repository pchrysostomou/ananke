//! Nodes that know each other by names, and packets that say which store they are for
//! (`ananke_sim::names`; ananke#43). Each course runs with the right node and with a broken one, on the
//! same seeds.
// D-308

use std::collections::BTreeSet;

use ananke_shard::identity::Variant;
use ananke_shard::invariants::all_for_moves;
use ananke_sim::{names, seeds, sweep};

/// How many of the tier's seeds fail `check`, and what the first of them says.
fn failing(check: impl Fn(u64) -> Result<(), String> + Sync + Send) -> (usize, usize, String) {
    let runs = sweep(seeds(), check);
    let all = runs.len();
    let failed: Vec<String> = runs.into_iter().filter_map(Result::err).collect();
    let first = failed.first().cloned().unwrap_or_default();
    (failed.len(), all, first)
}

/// Two nodes exchange their addresses while a yes to a vote is under way. The node that it reaches is not
/// the one that asked, and it has asked for the same term.
#[test]
fn a_yes_under_way_elects_nobody_else_when_two_nodes_exchange_addresses() {
    let course = |seed, rules| {
        let ran = names::exchanged(seed, rules);
        assert!(ran.late > 0, "seed {seed}: a yes comes a second time");
        ran
    };
    let (failed, all, first) = failing(|seed| {
        let ran = course(seed, Variant::Correct);
        if let Some(why) = ran.two_leaders() {
            return Err(format!("seed {seed}: {why}"));
        }
        if !ran.alone.is_empty() {
            let led = &ran.alone;
            return Err(format!(
                "seed {seed}: node 2 leads with nobody else up: {led:?}"
            ));
        }
        if ran.commit != BTreeSet::from([1, 2, 3]) {
            let commit = &ran.commit;
            return Err(format!(
                "seed {seed}: not all three are found again: {commit:?}"
            ));
        }
        Ok(())
    });
    assert_eq!(
        failed, 0,
        "the right node, {failed} of {all} seeds: {first}"
    );
    let (caught, all, first) = failing(|seed| {
        let ran = course(seed, Variant::NoReceiver);
        ran.two_leaders().map_or(Ok(()), Err)
    });
    println!("nobody asks for whom a packet is: two leaders on {caught} of {all} seeds: {first}");
    assert_eq!(caught, all, "the broken node has two leaders in one term");
}

/// Range 0 begins with the same bytes at each founding and at each re-seed, whatever addresses a file has.
#[test]
fn the_first_state_has_no_address_of_a_file() {
    let check = |seed, rules| {
        let ran = names::first_states(seed, rules);
        let [one, other] = &ran.founded;
        assert!(!one.is_empty(), "seed {seed}: a founding leaves a state");
        match (one == other, *one == ran.again) {
            (true, true) => Ok(()),
            (false, true) => Err("two foundings differ".to_owned()),
            (true, false) => Err("a re-seed differs from the founding".to_owned()),
            (false, false) => Err("two foundings differ, and a re-seed too".to_owned()),
        }
    };
    let (failed, all, first) = failing(|seed| check(seed, Variant::Correct));
    assert_eq!(
        failed, 0,
        "the right node, {failed} of {all} seeds: {first}"
    );
    let (caught, all, first) = failing(|seed| {
        let found = check(seed, Variant::AddressInTheFirstState);
        let both = Err("two foundings differ, and a re-seed too".to_owned());
        assert_eq!(found, both, "seed {seed}: the broken node");
        found
    });
    println!("a file's addresses in the first state: on {caught} of {all} seeds {first}");
    assert_eq!(caught, all, "the broken node shows its addresses");
}

/// An answer counts by the name of who gives it, where the question was asked of a name.
#[test]
fn a_collection_and_a_lookup_end_where_nodes_have_names() {
    let (failed, all, first) = failing(|seed| {
        let ran = names::to_the_end(seed, Variant::Correct);
        if ran.collected.is_none() || ran.looked_up.is_none() {
            let (one, other) = (ran.collected, ran.looked_up);
            return Err(format!(
                "seed {seed}: collected {one:?}, looked up {other:?}"
            ));
        }
        all_for_moves(&ran.records).map_err(|why| format!("seed {seed}: {why}"))
    });
    assert_eq!(
        failed, 0,
        "the right node, {failed} of {all} seeds: {first}"
    );
    let (caught, all, first) = failing(|seed| {
        let ran = names::to_the_end(seed, Variant::RealAddressAsFrom);
        let ended = (ran.collected, ran.looked_up);
        assert_eq!(ended, (None, None), "seed {seed}: the broken node ends one");
        Err("neither ends".to_owned())
    });
    println!("a sender by its address: on {caught} of {all} seeds {first}");
    assert_eq!(caught, all, "the broken node ends neither");
}
