//! A store that was built after a loss votes again (D-315), step by step on the cores.
//!
//! The first three are the shortest ways to break the rule that #457 proposed first: the leader says the word at the commit
//! of one fence for each server, and the store votes from then on, whatever it holds. Each elects two leaders in one term.
// D-315: a store that was built after a loss votes again.

use std::collections::{BTreeMap, BTreeSet};

use ananke_env::TraceEvent;
use ananke_raft::core::{Input, Variant, Variants};
use ananke_raft::message::Message;

use super::super::{Group, WINDOW, ids};
use super::{HEARTBEAT, TICK, election};

/// The rule that #457 proposed first.
fn first_proposal() -> Variants {
    Variants::of(&[
        Variant::WordBeforeTheStoreHoldsItsFence,
        Variant::OneFenceForAServer,
    ])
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

/// A new leader has not heard yet that server 2 lost its store. A change waits until it has: a store of which it knows
/// nothing is not one that needs no fence.
#[test]
fn a_change_waits_for_a_follower_that_a_new_leader_has_not_heard() {
    let counts = Variants::of(&[Variant::UnknownStoreCounts]);
    for (variants, broken) in [(counts, true), (Variants::default(), false)] {
        let mut group = Group::again(&[1, 2, 3], &[], variants);
        group.lose(2);
        assert!(group.wins(3, &[1, 3]), "{}", group.show());
        // A leader takes a change only once it has committed an entry of its term.
        group.beat(3, &[1, 3]);
        assert!(group.has_committed_all(3), "{}", group.show());
        group.step(3, Input::Change(ids(&[2, 3])));
        assert_eq!(
            group.has_a_joint_entry(3),
            broken,
            "a joint entry went in before server 2 was heard, or a broken leader waited\n{}",
            group.show()
        );
        let on = group.goes_on(3, &[1, 2, 3]) || group.comes_back(&[1, 2, 3]);
        assert_eq!(on, !broken, "{}", group.show());
        assert!(
            broken || group.has_changed_to(3, &[2, 3]) || !group.leads(3),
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
