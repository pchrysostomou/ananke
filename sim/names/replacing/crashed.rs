//! Three machines lose their power in one run, one after the other ([`three_crashes`]).
//!
//! While the first node is replaced that is one of the two others at S4, and then the new node behind both S4, so in
//! S5, in S6 or just behind them. While the second node is replaced it is one of the two others at S4, by the seed the
//! first new store or the third node, or it is the second new node behind both S4. Each of them has a slow disk, and
//! the power goes up to 50 ms behind the `Take`, or up to 150 ms behind the later S4. What the next start finds is
//! read from the disk, as in [`super::crashes`].
// D-323

use super::old::has_it;
use super::*;

/// The machine that writes at `place`, where node `of` with the store `lost` is replaced since `mark`, loses its power
/// and comes back. Gives whether the write was there, and `None` where its time has not come.
fn loses_its_power(
    it: &mut Course,
    place: Place,
    (of, lost): (u64, u64),
    mark: usize,
    seed: u64,
) -> Option<bool> {
    let id = place.at(of);
    let (at, to) = (it.places[&id].1, server_addr(it.places[&id].0));
    it.cluster.sim.set_disk_delay(at, SLOW.0, SLOW.1);
    let (step, new) = (Duration::from_millis(1), server_addr(10 + of));
    let asks = |record: &TraceRecord| {
        matches!(&record.event, TraceEvent::MessageSent { from, to: whom, payload, .. }
            if (*from, *whom) == (new, to)
                && matches!(Head::read(payload.bytes()), Read::Whole(head, _) if head.kind == Kind::Take))
    };
    let sim = &mut it.cluster.sim;
    let most = if let Place::Takes(_) = place {
        (0..6).find_map(|_| since(sim, mark, step, asks))?;
        50_000
    } else {
        for other in [1, 2, 3].into_iter().filter(|id| *id != of) {
            (0..6).find_map(|_| since(sim, mark, step, has_it(other, of, lost)))?;
        }
        150_000
    };
    sim.run_for(Duration::from_micros(seed * 7919 % most));
    let found = it.finds(id, away(seed));
    let there = found.is_some_and(|found| place.is_in(&found, of, lost));
    let (config, rules) = (it.file(id), it.rules);
    if id == of {
        let env = it.cluster.sim.env(at);
        env.clone()
            .spawn("node", founder(env, config, FOUNDING, rules));
    } else {
        starts(&it.cluster.sim, at, config, rules);
    }
    Some(there)
}

/// The course of this module's head.
///
/// # Errors
///
/// What is wrong, or which step did not come.
pub fn three_crashes(seed: u64, rules: Variant) -> Result<Steps, String> {
    let (first, second) = both(seed);
    let (mut it, wrote) = founded(seed, rules, vec![first, second]);
    let mut steps = Steps::new();
    cuts(seed, &wrote, 1);
    for (turn, of) in [first, second].into_iter().enumerate() {
        let mark = it.is_replaced(of, away(seed));
        let lost = it.lost[turn];
        let taker = Place::Takes(1 + (of + seed / 2 % 2) % 3);
        let places = match (turn, seed / 4 % 3) {
            (0, _) => vec![taker, Place::Joins],
            (_, 0) => vec![Place::Joins],
            _ => vec![taker],
        };
        for place in places {
            let Some(there) = loses_its_power(&mut it, place, (of, lost), mark, seed) else {
                return it.fails(format!("{place:?} never comes for node {of}"));
            };
            let step = match (turn, place, there) {
                (0, Place::Takes(_), true) => "the first time the power goes behind S4",
                (0, Place::Takes(_), false) => "the first time the power goes before S4",
                (0, _, true) => "the first time the power goes behind S6",
                (0, _, false) => "the first time the power goes before S6",
                (_, Place::Takes(_), true) => "the second time the power goes behind S4",
                (_, Place::Takes(_), false) => "the second time the power goes before S4",
                (_, _, true) => "the second time the power goes behind S6",
                (_, _, false) => "the second time the power goes before S6",
            };
            *steps.entry(step).or_default() += 1;
        }
        if comes(&mut it.cluster.sim, mark, has_its_place(of)).is_none() {
            return it.fails(format!("the new store of node {of} gets no place"));
        }
        if comes(&mut it.cluster.sim, mark, is_settled(of)).is_none() {
            return it.fails(format!("the new store of node {of} is not settled"));
        }
    }
    ends(it, &wrote, 1 + seed / 12 % 3, steps)
}
