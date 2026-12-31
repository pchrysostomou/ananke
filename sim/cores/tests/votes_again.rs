//! A store that was built after a loss votes again (D-315), step by step on the cores.
//!
//! The first three are the shortest ways to break the rule that #457 proposed first: the leader says the word at the commit
//! of one fence for each server, and the store votes from then on, whatever it holds. Each elects two leaders in one term.
// D-315: a store that was built after a loss votes again.

use std::collections::{BTreeMap, BTreeSet};

use ananke_env::TraceEvent;
use ananke_raft::core::{Input, Variant, Variants};
use ananke_raft::message::Message;
use ananke_raft::types::ServerId;

use super::super::{Group, WINDOW, ids};
use super::{HEARTBEAT, TICK, election};

/// The rule that #457 proposed first.
fn first_proposal() -> Variants {
    Variants::of(&[
        Variant::WordBeforeTheStoreHoldsItsFence,
        Variant::OneFenceForAServer,
    ])
}

/// The leader that does not ask whether a joint entry can do without the servers that have no vote.
// D-317
fn asks_nobody() -> Variants {
    Variants::of(&[Variant::AsksNobodyWhoStays])
}

fn is_yes(message: &Message) -> bool {
    matches!(message, Message::RequestVoteResponse { .. })
}

impl Group {
    /// Server 1 leads these voters, whose rebuilt stores vote again, and has committed a write.
    fn again(voters: &[u64], spares: &[u64], variants: Variants) -> Self {
        let mut group = Self::new(voters, spares, variants);
        (group.names, group.again) = (true, true);
        for &id in voters.iter().chain(spares) {
            group.restart(id);
        }
        group.elect(1, voters);
        group.propose(1, "a");
        group.settle(voters);
        group.beat(1, voters);
        group
    }

    /// Leader 1's heartbeats go round among these, and no entry reaches server `bare`.
    fn beats_past(&mut self, among: &[u64], bare: u64) {
        for _ in 0..6 {
            self.clock += TICK * HEARTBEAT;
            self.tick(1, HEARTBEAT);
            self.settle_where(|from, to, message| {
                let filled = match message {
                    Message::AppendEntries { entries, .. }
                    | Message::SettledAppend { entries, .. } => to == bare && !entries.is_empty(),
                    _ => false,
                };
                among.contains(&from) && among.contains(&to) && !filled
            });
            self.wire.retain(|&(_, to, _)| to != bare);
        }
    }

    /// Whether `id` is elected by these, who have heard no leader for a while. Nothing but the election arrives.
    pub(super) fn wins(&mut self, id: u64, by: &[u64]) -> bool {
        // A leader asks once in a window whom it has heard, so it can take two of them until it leads no longer. As long
        // as it does, it votes for nobody.
        for &each in by {
            self.tick(each, if each == id { 0 } else { WINDOW });
            for _ in 0..2 * WINDOW {
                self.tick(each, u64::from(self.leads(each)));
            }
            assert!(!self.leads(each), "{}", self.show());
        }
        self.wins_at_once(id, by)
    }

    /// The same, and no time has passed for the others.
    fn wins_at_once(&mut self, id: u64, by: &[u64]) -> bool {
        self.wire.clear();
        for _ in 0..100 {
            self.tick(id, 1);
            self.settle_where(|from, to, message| {
                let other = if from == id { to } else { from };
                (from == id || to == id) && by.contains(&other) && election(message)
            });
            if self.leads(id) {
                return true;
            }
        }
        false
    }

    /// Server `id` stands, `by` would vote for it, and `voter` does. What the others were asked for and `voter`'s yes stay
    /// under way.
    fn stands_and_waits(&mut self, id: u64, by: &[u64], voter: u64) -> Vec<(u64, u64, Message)> {
        by.iter().for_each(|&other| self.tick(other, WINDOW));
        self.wire.clear();
        for _ in 0..100 {
            self.tick(id, 1);
            self.settle_where(|from, to, message| {
                let asked = matches!(message, Message::RequestVote { .. }) && to != voter;
                let other = if from == id { to } else { from };
                let between = (from == id || to == id) && by.contains(&other);
                between && election(message) && !asked && !is_yes(message)
            });
            if self
                .wire
                .iter()
                .any(|(from, _, message)| *from == voter && is_yes(message))
            {
                return std::mem::take(&mut self.wire);
            }
        }
        panic!("server {voter} did not vote for {id}\n{}", self.show());
    }

    /// What was under way arrives, where `these` says so.
    fn arrives(
        &mut self,
        late: &[(u64, u64, Message)],
        these: impl Fn(u64, u64, &Message) -> bool,
    ) {
        for (from, to, message) in late {
            if these(*from, *to, message) {
                self.deliver(*from, *to, message.clone());
            }
        }
    }

    /// Leader 1 is asked for these voters. Server `id` takes the entry of that change, and its answer stays under way.
    fn takes_and_answers_late(&mut self, id: u64, voters: &[u64]) -> Vec<(u64, u64, Message)> {
        self.step(1, Input::Change(ids(voters)));
        self.settle_where(|from, to, _| (from, to) == (1, id));
        let late = self.hold(id, 1);
        let (has, last) = (self.core(id).last_index(), self.core(1).last_index());
        assert!(has == last && !late.is_empty(), "{}", self.show());
        late
    }

    /// The terms that two servers have led.
    fn led_twice(&self) -> Vec<u64> {
        let mut leaders: BTreeMap<u64, BTreeSet<u64>> = BTreeMap::new();
        for event in &self.events {
            if let TraceEvent::RaftLeader { server, term, .. } = event {
                leaders.entry(*term).or_default().insert(*server);
            }
        }
        leaders.retain(|_, servers| servers.len() > 1);
        leaders.into_keys().collect()
    }

    /// Two servers have led one term if `broken`. Otherwise none have, the verdict is good, and the group goes on.
    fn has_two_leaders(mut self, broken: bool, all: &[u64]) {
        assert_eq!(
            self.led_twice().len(),
            usize::from(broken),
            "{}",
            self.show()
        );
        assert_eq!(self.verdict().is_err(), broken, "{:?}", self.verdict());
        if !broken {
            assert!(self.comes_back(all), "{}", self.show());
            self.verdict().unwrap();
        }
    }

    /// The servers whose silence ended a change, in the order of the trace.
    fn given_up(&self) -> Vec<u64> {
        let of = |event: &TraceEvent| match event {
            TraceEvent::RaftChangeGivenUp { silent, .. } => Some(*silent),
            _ => None,
        };
        self.events.iter().filter_map(of).collect()
    }

    fn has_a_joint_entry(&self, id: u64) -> bool {
        self.core(id).membership().new_voters.is_some()
    }
}

/// Server 4 takes the place of server 3, which is away and does not know it. Then server 2 loses its store. Its fence is
/// committed with server 4, and server 2 holds nothing yet. Told at once, it votes for server 3 by the old voters, and
/// server 4 is elected in the same term by the new ones.
#[test]
fn a_store_that_does_not_hold_its_fence_has_no_vote_for_a_server_that_was_taken_out() {
    for (variants, broken) in [(first_proposal(), true), (Variants::default(), false)] {
        let mut group = Group::again(&[1, 2, 3], &[4], variants);
        group.change(1, &[1, 2, 4], &[1, 2, 4]);
        group.lose(2);
        group.beats_past(&[1, 2, 4], 2);
        assert_eq!(group.fences(), 1, "{}", group.show());
        assert_eq!(group.core(2).votes_again(), broken, "{}", group.show());
        assert_eq!(group.wins(3, &[2, 3]), broken, "{}", group.show());
        assert!(group.wins(4, &[1, 4]), "{}", group.show());
        group.has_two_leaders(broken, &[1, 2, 4]);
    }
}

/// Server 2 is told, votes for server 3 in the next term, and loses that store too. The yes is still under way. With one
/// fence for the server the next store is told by the fence from before that vote, and votes for server 1 in the same term.
#[test]
fn each_store_of_a_server_has_its_own_fence() {
    for (variants, broken) in [(first_proposal(), true), (Variants::default(), false)] {
        let mut group = Group::again(&[1, 2, 3], &[], variants);
        group.lose(2);
        group.pass(&[1, 2, 3], 2 * WINDOW);
        assert!(group.core(2).votes_again(), "{}", group.show());
        let late = group.stands_and_waits(3, &[2, 3], 2);
        group.lose(2);
        for _ in 0..6 {
            group.beat(1, &[1, 2]);
        }
        assert_eq!(group.core(2).votes_again(), broken, "{}", group.show());
        assert_eq!(group.wins(1, &[1, 2]), broken, "{}", group.show());
        group.arrives(&late, |_, _, message| is_yes(message));
        assert!(group.leads(3), "{}", group.show());
        group.has_two_leaders(broken, &[1, 2, 3]);
    }
}

/// Of five servers, server 3 votes for server 5 and loses its store, and is told. Then server 2 loses its store and holds
/// nothing yet. Told at once, it is server 5's third vote, and server 4 is elected in the same term by the others.
#[test]
fn two_lost_stores_of_five_elect_no_second_leader() {
    for (variants, broken) in [(first_proposal(), true), (Variants::default(), false)] {
        let mut group = Group::again(&[1, 2, 3, 4, 5], &[], variants);
        let late = group.stands_and_waits(5, &[2, 3, 5], 3);
        group.lose(3);
        group.pass(&[1, 2, 3, 4], 2 * WINDOW);
        assert!(group.core(3).votes_again(), "{}", group.show());
        group.lose(2);
        group.beats_past(&[1, 2, 3, 4], 2);
        assert_eq!(group.core(2).votes_again(), broken, "{}", group.show());
        group.tick(2, WINDOW);
        group.wire.clear();
        group.arrives(&late, |_, to, _| to == 2);
        let answers = std::mem::take(&mut group.wire);
        group.arrives(&answers, |_, to, message| to == 5 && is_yes(message));
        group.arrives(&late, |_, _, message| is_yes(message));
        assert_eq!(group.leads(5), broken, "{}", group.show());
        assert!(group.wins(4, &[1, 3, 4]), "{}", group.show());
        group.has_two_leaders(broken, &[1, 2, 3, 4, 5]);
    }
}

/// A store that votes again owes its leader what it promised, over a restart too. One that forgets it votes a moment later
/// for a server that heard no leader, and the old leader serves a read by its lease that misses the new one's write.
#[test]
fn a_store_that_votes_again_keeps_its_promise_over_a_restart() {
    let forgets = Variants::of(&[Variant::ToldStorePromisesNothing]);
    for (variants, broken) in [(forgets, true), (Variants::default(), false)] {
        let mut group = Group::again(&[1, 2, 3], &[], variants);
        group.lose(2);
        // So long that leader 1 trusts the others' clocks, without which it has no lease.
        group.pass(&[1, 2, 3], 60 * WINDOW);
        assert!(group.core(2).votes_again(), "{}", group.show());
        group.tick(3, WINDOW);
        group.beat(1, &[1, 2]);
        group.restart(2);
        assert_eq!(
            group.wins_at_once(3, &[2, 3]),
            broken,
            "whether server 3 is elected while the promise of server 2 to leader 1 runs\n{}",
            group.show()
        );
        if broken {
            group.propose(3, "b");
            group.settle(&[2, 3]);
            group.beat(3, &[2, 3]);
        }
        assert!(group.core(1).lease_holds(group.clock), "{}", group.show());
        group.read(1);
        let verdict = group.verdict();
        assert_eq!(verdict.is_err(), broken, "{verdict:?}");
        assert!(!broken || verdict.unwrap_err().starts_with("a stale read"));
    }
}

/// Leader 1 hears that server 2 has lost its store, and then a late answer of the lost one, which has no mark. The fence is
/// open still, and a change to fewer voters waits for it: beside a joint entry nobody could commit the fence.
#[test]
fn a_late_answer_of_a_lost_store_lets_no_change_past_its_open_fence() {
    let mut group = Group::again(&[1, 2, 3], &[], Variants::default());
    group.propose(1, "b");
    group.settle_where(|from, to, _| (from, to) == (1, 2));
    let late = group.hold(2, 1);
    assert!(!late.is_empty(), "{}", group.show());
    group.wire.clear();
    group.lose(2);
    group.beat(1, &[1, 2]);
    assert_eq!(group.fences(), 1, "{}", group.show());
    group.step(1, Input::Change(ids(&[1, 2])));
    group.arrives(&late, |_, _, _| true);
    assert!(group.overheard > 0, "the answer came after the mark");
    group.tick(1, HEARTBEAT);
    assert!(
        !group.has_a_joint_entry(1),
        "a joint entry went in past the open fence\n{}",
        group.show()
    );
    assert!(
        group.goes_on(1, &[1, 2, 3]) || group.comes_back(&[1, 2, 3]),
        "{}",
        group.show()
    );
    group.verdict().unwrap();
}

/// A new leader has not heard yet that server 2 lost its store and answers without one. A change that keeps server 2 waits
/// until it has: a store of which it knows nothing is not one that needs no fence. Meanwhile server 4 loses its store as well,
/// and the old voters settle that. With the joint entry in force the fence of server 4 would need server 2.
#[test]
fn a_change_waits_for_a_follower_that_a_new_leader_has_not_heard() {
    let counts = Variants::of(&[Variant::UnknownStoreCounts]);
    let (all, to) = ([1, 2, 3, 4], [1, 2, 4]);
    for (variants, broken) in [(counts, true), (Variants::default(), false)] {
        let mut group = Group::again(&[1, 2, 3], &[4], variants);
        group.without_a_store(2);
        assert!(group.wins(1, &[1, 3]), "{}", group.show());
        // A leader takes a change only once it has committed an entry of its term.
        group.beat(1, &[1, 3]);
        assert!(group.has_committed_all(1), "{}", group.show());
        group.step(1, Input::Change(ids(&to)));
        // The answers of server 2 are late, and it is not silent for two election timeouts yet.
        group.pass(&[1, 3, 4], WINDOW);
        assert_eq!(
            group.has_a_joint_entry(1) || group.has_changed_to(1, &to),
            broken,
            "a joint entry went in before server 2 was heard, or a broken leader waited\n{}",
            group.show()
        );
        group.lose(4);
        group.beat(1, &[1, 3, 4]);
        group.pass(&all, 2 * WINDOW);
        group.gets_a_store(2);
        let on = group.goes_on(1, &all) || group.comes_back(&all);
        assert_eq!(on, !broken, "{}", group.show());
        assert!(
            broken || group.has_changed_to(1, &to) || !group.leads(1),
            "{}",
            group.show()
        );
    }
}

/// A server that is gone does not hold up the change that takes it out, though its leader never learns whether its store was
/// lost: neither the leader that heard it before nor a later one that never did.
#[test]
fn a_server_that_is_gone_does_not_hold_up_its_own_removal() {
    for later in [false, true] {
        let mut group = Group::again(&[1, 2, 3], &[4], Variants::default());
        group.drop_all_of(2);
        let leader = if later { 3 } else { 1 };
        assert!(!later || group.wins(3, &[1, 3]), "{}", group.show());
        group.beat(leader, &[1, 3]);
        assert!(group.has_committed_all(leader), "{}", group.show());
        group.step(leader, Input::Change(ids(&[1, 3, 4])));
        group.pass(&[1, 3, 4], 6 * WINDOW);
        assert!(
            group.has_changed_to(leader, &[1, 3, 4]),
            "the change that takes server 2 out waits for it, under a later leader: {later}\n{}",
            group.show()
        );
        group.verdict().unwrap();
    }
}

/// Server 2 answers without a store, and the change that takes it out goes in all the same (D-317).
#[test]
fn a_server_without_a_store_does_not_hold_up_its_own_removal() {
    let all = [1, 2, 3, 4];
    let mut group = Group::again(&[1, 2, 3], &[4], Variants::default());
    group.without_a_store(2);
    group.pass(&all, 2 * WINDOW);
    group.step(1, Input::Change(ids(&[1, 3, 4])));
    group.pass(&all, 20 * WINDOW);
    assert!(
        group.has_changed_to(1, &[1, 3, 4]),
        "the change that takes server 2 out waits for its store\n{}",
        group.show()
    );
    assert!(group.goes_on(1, &all), "{}", group.show());
    group.verdict().unwrap();
}

/// Server 2 answers without a store, and a change to fewer voters keeps it (D-317). With the joint entry in force the fence of
/// its next store needs a majority of the new voters without it, and there is none. So the entry waits for that store.
#[test]
fn a_change_waits_for_a_voter_without_a_store_that_it_needs() {
    for (variants, broken) in [(asks_nobody(), true), (Variants::default(), false)] {
        let (all, to) = ([1, 2, 3, 4], [1, 2]);
        let mut group = Group::again(&[1, 2, 3], &[4], variants);
        group.without_a_store(2);
        group.pass(&all, 2 * WINDOW);
        group.step(1, Input::Change(ids(&to)));
        group.pass(&all, 6 * WINDOW);
        let early = group.has_a_joint_entry(1) || group.has_changed_to(1, &to);
        group.gets_a_store(2);
        let on = group.goes_on(1, &all) || group.comes_back(&all);
        let words = "a change to fewer voters stopped the group";
        assert_eq!(on, !broken, "{words}, {variants:?}\n{}", group.show());
        assert_eq!(early, broken, "{}", group.show());
        assert!(broken || group.has_changed_to(1, &to), "{}", group.show());
        assert!(broken || group.verdict().is_ok(), "{:?}", group.verdict());
    }
}

/// Server 2 answers without a store, and a move from server 3 to server 4 keeps it (D-317). The others are a majority of the
/// old voters and of the new ones, so the change waits for nobody, and they commit the fence of server 2's next store. Then
/// server 4 loses its store as well, and that loss is settled with server 2.
#[test]
fn a_change_goes_in_beside_a_voter_without_a_store_that_it_can_do_without() {
    let (all, to) = ([1, 2, 3, 4], [1, 2, 4]);
    let mut group = Group::again(&[1, 2, 3], &[4], Variants::default());
    group.without_a_store(2);
    group.pass(&all, 2 * WINDOW);
    group.step(1, Input::Change(ids(&to)));
    group.pass(&all, 6 * WINDOW);
    assert!(
        group.has_changed_to(1, &to),
        "a move waits for a voter without a store, and the others are a majority of both sets\n{}",
        group.show()
    );
    group.gets_a_store(2);
    group.pass(&all, 2 * WINDOW);
    group.lose(4);
    assert!(group.goes_on(1, &all), "{}", group.show());
    group.verdict().unwrap();
}

/// Of five voters server 5 is gone, and server 3 answers without a store and never gets one. The change that replaces server 5
/// keeps server 3 and goes in (D-317). While it waited every other change was refused, also one that takes server 3 out.
#[test]
fn a_server_that_is_gone_is_replaced_beside_one_without_a_store() {
    let to = [1, 2, 3, 4, 6];
    let mut group = Group::again(&[1, 2, 3, 4, 5], &[6], Variants::default());
    group.drop_all_of(5);
    group.without_a_store(3);
    group.pass(&to, 3 * WINDOW);
    group.step(1, Input::Change(ids(&to)));
    group.pass(&to, 6 * WINDOW);
    assert!(
        group.has_changed_to(1, &to),
        "the change that replaces server 5 waits for server 3, which has no store\n{}",
        group.show()
    );
    assert!(group.goes_on(1, &to), "{}", group.show());
    group.verdict().unwrap();
}

/// Server 2 takes the entry that a change to 1 and 2 waits for, and its answer is late (D-317). It loses its store and answers
/// without one, and then the late answer comes. The leader has heard of the loss by then, so that answer counts for nothing:
/// with the joint entry in force nobody could commit the fence of server 2's next store. The leader can have heard of the loss
/// from the install of another store too, and then of a late install of the lost one, which says the number of the late answer.
#[test]
fn a_late_answer_of_a_lost_store_brings_no_joint_entry_in() {
    let all = [1, 2, 3];
    for (late, installs) in [(false, false), (true, false), (true, true)] {
        let mut group = Group::again(&all, &[], Variants::default());
        let (to, incarnation) = (ServerId(2), group.stores[&2].incarnation);
        let index = group.core(1).commit();
        let answer = group.takes_and_answers_late(2, &[1, 2]);
        group.without_a_store(2);
        if installs {
            for incarnation in [incarnation + 1, incarnation] {
                let installed = Input::SnapshotInstalled {
                    to,
                    index,
                    incarnation,
                };
                group.step(1, installed);
            }
        } else {
            group.beat(1, &all);
        }
        group.arrives(&answer, |_, _, _| late);
        let early = group.has_a_joint_entry(1);
        group.gets_a_store(2);
        assert!(
            group.goes_on(1, &all) || group.comes_back(&all),
            "an answer from before a loss that the leader had heard of stopped the group, the answer came: {late}, \
             behind an install: {installs}\n{}",
            group.show()
        );
        assert!(!early, "{}", group.show());
        assert!(group.has_changed_to(1, &[1, 2]), "{}", group.show());
        group.verdict().unwrap();
    }
}

/// The same, and server 2 has its next store when the late answer comes. The fence of that store is committed, and its word is
/// under way (D-317). Leader 1 restarts before the word arrives, and server 2 votes for nobody without it. With a joint entry
/// to 1 and 2 in its log leader 1 could not be elected again. If it goes on instead, the change goes in once server 2 has the
/// word and has taken the entry that leader 1 appended after the late answer, though nobody writes.
#[test]
fn a_late_answer_of_a_lost_store_does_not_vote_for_the_next_one() {
    let all = [1, 2, 3];
    for (late, restarts) in [(false, true), (true, true), (true, false)] {
        let mut group = Group::again(&all, &[], Variants::default());
        let answer = group.takes_and_answers_late(2, &[1, 2]);
        group.lose(2);
        group.beat(1, &[1, 2]);
        assert_eq!(group.fences(), 1, "{}", group.show());
        group.settle(&[1, 3]);
        assert!(group.has_committed_all(1), "{}", group.show());
        group.arrives(&answer, |_, _, _| late);
        let early = group.has_a_joint_entry(1);
        if !restarts {
            group.pass(&all, 2 * WINDOW);
            assert!(
                group.has_changed_to(1, &[1, 2]),
                "a change waits for an entry that nobody appends\n{}",
                group.show()
            );
            continue;
        }
        group.wire.clear();
        group.restart(1);
        assert!(
            group.comes_back(&all),
            "an answer of the lost store counted for the next one and stopped the group, the answer came: {late}\n{}",
            group.show()
        );
        assert!(!early, "{}", group.show());
        group.verdict().unwrap();
    }
}

/// Server 2 has been silent for longer than two election timeouts, and a change to fewer voters keeps it (D-317). The joint
/// entry waits until it is heard again: it could not be committed before, and server 2 may have lost its store.
#[test]
fn a_change_waits_for_a_silent_voter_that_it_cannot_do_without() {
    for (lost, variants, on) in [
        (true, asks_nobody(), false),
        (false, asks_nobody(), true),
        (true, Variants::default(), true),
        (false, Variants::default(), true),
    ] {
        let mut group = Group::again(&[1, 2, 3], &[], variants);
        group.drop_all_of(2);
        group.pass(&[1, 3], 3 * WINDOW);
        group.step(1, Input::Change(ids(&[1, 2])));
        group.pass(&[1, 3], 3 * WINDOW);
        let early = group.has_a_joint_entry(1);
        if lost {
            group.lose(2);
        } else {
            group.restart(2);
        }
        let all = [1, 2, 3];
        let goes = group.goes_on(1, &all) || group.comes_back(&all);
        assert_eq!(
            goes,
            on,
            "a change that keeps a silent voter stopped the group, or a broken leader did not, its store lost: {lost}, \
             {variants:?}\n{}",
            group.show()
        );
        let broken = variants != Variants::default();
        assert_eq!(early, broken, "{}", group.show());
        assert!(
            broken || group.has_changed_to(1, &[1, 2]),
            "{}",
            group.show()
        );
        assert!(!on || group.verdict().is_ok(), "{:?}", group.verdict());
    }
}

/// Server 3 loses its store and answers without one, and before leader 1 hears of it, it is asked for the voters 2 and 3
/// (D-317). The last answer of server 3 was good and is a moment old. The joint entry waits for one that is newer than the
/// request.
#[test]
fn a_change_waits_for_answers_that_are_newer_than_its_request() {
    let all = [1, 2, 3];
    let mut group = Group::again(&all, &[], Variants::default());
    group.without_a_store(3);
    group.step(1, Input::Change(ids(&[2, 3])));
    group.pass(&all, 6 * WINDOW);
    let early = group.has_a_joint_entry(1);
    group.gets_a_store(3);
    assert!(
        group.goes_on(1, &all) || group.comes_back(&all),
        "a change counted on an answer older than its request and stopped the group\n{}",
        group.show()
    );
    assert!(!early, "{}", group.show());
    assert!(group.has_changed_to(2, &[2, 3]), "{}", group.show());
    group.verdict().unwrap();
}

/// Server 2 has its next store and has taken all of the log, and a change to 1 and 2 waits for its fence (D-317). Server 3
/// acknowledges the fence, and leader 1 restarts before its word reaches server 2, which votes for nobody without it. So the
/// joint entry waits until server 2 has the word: the commit alone is not enough.
#[test]
fn a_change_waits_until_a_voter_that_it_needs_has_the_word() {
    let all = [1, 2, 3];
    let mut group = Group::again(&all, &[], Variants::default());
    group.lose(2);
    group.beat(1, &[1, 2]);
    group.step(1, Input::Change(ids(&[1, 2])));
    let last = group.core(1).last_index();
    group.settle(&[1, 2]);
    assert_eq!(group.core(2).last_index(), last, "{}", group.show());
    assert!(group.core(1).commit() < last, "{}", group.show());
    group.settle(&[1, 3]);
    assert!(group.core(1).commit() >= last, "{}", group.show());
    let early = group.has_a_joint_entry(1);
    group.wire.clear();
    group.restart(1);
    assert!(
        group.comes_back(&all),
        "a change counted on a store that had not been told and stopped the group\n{}",
        group.show()
    );
    assert!(!early, "{}", group.show());
    group.verdict().unwrap();
}

/// Server 2 has taken the entry that a change to 2 and 4 waits for, and falls silent while server 4 still catches up (D-317).
/// Once server 4 has, the joint entry waits for server 2: it may have lost its store since, and here it has.
#[test]
fn a_change_waits_for_a_voter_that_fell_silent_after_it_took_the_entry() {
    let all = [1, 2, 3, 4];
    let mut group = Group::again(&[1, 2, 3], &[4], Variants::default());
    group.step(1, Input::Change(ids(&[2, 4])));
    group.settle(&[1, 2, 3]);
    assert!(group.has_committed_all(1), "{}", group.show());
    group.drop_all_of(2);
    group.pass(&[1, 3], 3 * WINDOW);
    group.lose(2);
    group.pass(&[1, 3, 4], WINDOW);
    let early = group.has_a_joint_entry(1);
    assert!(
        group.goes_on(1, &all) || group.comes_back(&all),
        "a change counted on a voter that had fallen silent and stopped the group\n{}",
        group.show()
    );
    assert!(!early, "{}", group.show());
    assert!(group.has_changed_to(4, &[2, 4]), "{}", group.show());
    group.verdict().unwrap();
}

/// The servers 4 and 5 that a change brings in have taken its entry, and of the voters in force only leader 1 has (D-317).
/// The joint entry cannot be committed yet, and waits for one of them.
#[test]
fn a_change_waits_for_a_majority_of_the_voters_in_force() {
    let mut group = Group::again(&[1, 2, 3], &[4, 5], Variants::default());
    group.step(1, Input::Change(ids(&[1, 4, 5])));
    group.settle(&[1, 4, 5]);
    for id in [4, 5] {
        let (has, last) = (group.core(id).last_index(), group.core(1).last_index());
        assert_eq!(has, last, "{}", group.show());
    }
    assert!(
        !group.has_a_joint_entry(1),
        "a change went in before a majority of the voters in force had taken its entry\n{}",
        group.show()
    );
    group.settle(&[1, 2, 3, 4, 5]);
    assert!(group.has_changed_to(1, &[1, 4, 5]), "{}", group.show());
    group.verdict().unwrap();
}

/// A change that adds nobody waits for a majority to take its entry (D-317), and for nothing else: their answers bring the
/// joint entry in, and no heartbeat has to come first.
#[test]
fn the_answers_that_a_change_waits_for_bring_it_in() {
    let mut group = Group::again(&[1, 2, 3], &[], Variants::default());
    group.step(1, Input::Change(ids(&[1, 2])));
    assert!(!group.has_a_joint_entry(1), "{}", group.show());
    group.settle(&[1, 2, 3]);
    assert!(
        group.has_changed_to(1, &[1, 2]),
        "the answers that a change waited for did not bring it in\n{}",
        group.show()
    );
    group.verdict().unwrap();
}

/// Servers 4 and 5 of five are gone. The change that replaces server 4 keeps server 5, and goes in: the others are a majority
/// of the old voters and of the new ones (D-317). Else each of the two would hold up the replacement of the other.
#[test]
fn of_two_servers_that_are_gone_each_can_be_replaced() {
    let mut group = Group::again(&[1, 2, 3, 4, 5], &[6], Variants::default());
    for gone in [4, 5] {
        group.drop_all_of(gone);
    }
    let up = [1, 2, 3, 6];
    group.pass(&up, 3 * WINDOW);
    group.step(1, Input::Change(ids(&[1, 2, 3, 5, 6])));
    group.pass(&up, 6 * WINDOW);
    assert!(
        group.has_changed_to(1, &[1, 2, 3, 5, 6]),
        "the change that replaces server 4 waits for server 5\n{}",
        group.show()
    );
    group.verdict().unwrap();
}

/// A change to fewer voters keeps server 2, which is gone. While it waits every other change is refused, also the one that
/// replaces server 2. After ten maximum election timeouts it is given up (D-317), and that one goes in. Or server 2 is back
/// by then, and the leader counts it as before.
#[test]
fn a_change_that_needs_a_silent_voter_is_given_up() {
    for back in [false, true] {
        let mut group = Group::again(&[1, 2, 3], &[4], Variants::default());
        group.drop_all_of(2);
        let up = [1, 3, 4];
        group.pass(&up, 3 * WINDOW);
        group.step(1, Input::Change(ids(&[1, 2])));
        group.pass(&up, 19 * WINDOW);
        group.step(1, Input::Change(ids(&[1, 3, 4])));
        assert_eq!(group.given_up(), [], "too early\n{}", group.show());
        group.pass(&up, 2 * WINDOW);
        assert_eq!(
            group.given_up(),
            [2],
            "the change waits for a server that is gone\n{}",
            group.show()
        );
        assert!(!group.core(1).changing(), "{}", group.show());
        if back {
            group.restart(2);
            assert!(group.goes_on(1, &[1, 2, 3, 4]), "{}", group.show());
        } else {
            group.step(1, Input::Change(ids(&[1, 3, 4])));
            group.pass(&up, 6 * WINDOW);
            assert!(group.has_changed_to(1, &[1, 3, 4]), "{}", group.show());
        }
        group.verdict().unwrap();
    }
}

/// Server 5 is gone and stays a voter, server 3 stays too and answers without a store, and the change puts server 6 in server
/// 4's place. It waits for server 6, which has no store either, for longer than ten maximum election timeouts, and is not
/// given up for server 5 or server 3: the others are a majority of the new voters (D-317). Once server 6 has a store the
/// change goes in, and server 3 has none still.
#[test]
fn a_change_that_can_do_without_a_silent_voter_is_not_given_up() {
    let to = [1, 2, 3, 5, 6];
    let mut group = Group::again(&[1, 2, 3, 4, 5], &[6], Variants::default());
    group.drop_all_of(5);
    group.without_a_store(3);
    group.without_a_store(6);
    let up = [1, 2, 3, 4, 6];
    group.pass(&up, 3 * WINDOW);
    group.step(1, Input::Change(ids(&to)));
    group.pass(&up, 30 * WINDOW);
    assert_eq!(
        group.given_up(),
        [],
        "the change can do without the servers 3 and 5\n{}",
        group.show()
    );
    assert!(!group.has_a_joint_entry(1), "{}", group.show());
    group.gets_a_store(6);
    group.pass(&up, 6 * WINDOW);
    assert!(group.has_changed_to(1, &to), "{}", group.show());
    group.verdict().unwrap();
}

/// A change to fewer voters needs server 2, which answers without a store and never gets one (D-317). Ten maximum election
/// timeouts after the request it is given up, and not a tick before. Then the change that takes server 2 out goes in.
#[test]
fn a_change_that_needs_a_server_without_a_store_is_given_up() {
    let all = [1, 2, 3, 4];
    let mut group = Group::again(&[1, 2, 3], &[4], Variants::default());
    group.without_a_store(2);
    group.pass(&all, 3 * WINDOW);
    group.step(1, Input::Change(ids(&[1, 2])));
    group.pass(&all, 20 * WINDOW - 1);
    assert_eq!(group.given_up(), [], "too early\n{}", group.show());
    group.pass(&all, 1);
    assert_eq!(
        group.given_up(),
        [2],
        "the change waits for a server that has no store\n{}",
        group.show()
    );
    group.step(1, Input::Change(ids(&[1, 3, 4])));
    group.pass(&all, 6 * WINDOW);
    assert!(group.has_changed_to(1, &[1, 3, 4]), "{}", group.show());
    group.verdict().unwrap();
}
