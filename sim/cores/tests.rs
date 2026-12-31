//! The directed schedules of [`super::Group`] (#348, D-212). Each is asserted on the correct
//! core, and some also on the variant that leaves out the part of the rule that they are about.

use ananke_env::TraceEvent;
use ananke_raft::core::{Input, Variant, Variants};
use ananke_raft::invariants;
use ananke_raft::message::Message;
use ananke_raft::types::{Configuration, Payload, ServerId};

use super::{Group, Store, TICK, WINDOW, ids};

/// A leader's heartbeat is due every this many ticks.
const HEARTBEAT: u64 = 2;

mod votes_again;

/// The leader before D-212.
fn before() -> Variants {
    Variants::of(&[Variant::ReseededCountsAtOnce])
}

/// The leader before D-231, whose joint entry waits for no fence of a voter that stays.
fn beside_a_fence() -> Variants {
    Variants::of(&[Variant::JointEntryBesideAnOpenFence])
}

/// The leader before D-231, whose open rounds a late answer of a lost store ends.
fn keeps_the_round() -> Variants {
    Variants::of(&[Variant::LostStoreEndsTheOpenRound])
}

/// The leader before D-042, which ignores that another store answers it.
fn ignores_a_new_store() -> Variants {
    Variants::of(&[Variant::IgnoreIncarnation])
}

/// Whether a message belongs to an election. What a new leader sends as it takes office does
/// not.
fn election(message: &Message) -> bool {
    !matches!(
        message,
        Message::AppendEntries { .. } | Message::AppendEntriesResponse { .. }
    )
}

impl Group {
    fn new(voters: &[u64], spares: &[u64], variants: Variants) -> Self {
        Self::numbered(voters, spares, variants, false, 1)
    }

    /// Whether `id` leads and has committed its whole log.
    fn has_committed_all(&self, id: u64) -> bool {
        self.leads(id) && self.core(id).commit() == self.core(id).last_index()
    }

    /// Delivers what is under way between these servers, and what that brings about, until
    /// none is left. The rest stays under way.
    fn settle(&mut self, among: &[u64]) {
        self.settle_where(|from, to, _| among.contains(&from) && among.contains(&to));
    }

    /// Delivers what `lets` lets through until none of it is left.
    ///
    /// # Panics
    ///
    /// Panics on servers that answer each other without end, and shows the last of it.
    fn settle_where(&mut self, lets: impl Fn(u64, u64, &Message) -> bool) {
        const ENDLESS: usize = 5_000;
        let mut last = Vec::new();
        for delivered in 0.. {
            let Some(at) = self
                .wire
                .iter()
                .position(|(from, to, message)| lets(*from, *to, message))
            else {
                return;
            };
            let (from, to, message) = self.wire.remove(at);
            if delivered >= ENDLESS {
                last.push(format!("{from} to {to}: {message:?}"));
            }
            assert!(delivered < ENDLESS + 12, "no end: {last:#?}");
            self.deliver(from, to, message);
        }
    }

    /// An operator empties the disk of a server that the group has removed, and starts it
    /// under its old id to be added again. The texts forbid it: such a server comes back
    /// under a new id (D-212).
    fn wipe(&mut self, id: u64) {
        self.emptied(id);
        self.stores.insert(id, Store::fresh(&[]));
        self.restart(id);
    }

    /// `leader` sends a heartbeat, and these servers hear each other.
    fn beat(&mut self, leader: u64, among: &[u64]) {
        self.clock += TICK * HEARTBEAT;
        self.tick(leader, HEARTBEAT);
        self.settle(among);
    }

    /// Time passes for these servers, and they hear each other.
    fn pass(&mut self, among: &[u64], ticks: u64) {
        for _ in 0..ticks {
            self.clock += TICK;
            for &id in among {
                self.tick(id, 1);
            }
            self.settle(among);
        }
    }

    /// Takes what is under way from one server to another off the wire, to arrive late.
    fn hold(&mut self, from: u64, to: u64) -> Vec<(u64, u64, Message)> {
        let between = |sent: &(u64, u64, Message)| (sent.0, sent.1) == (from, to);
        let (held, rest) = std::mem::take(&mut self.wire)
            .into_iter()
            .partition(between);
        self.wire = rest;
        held
    }

    /// Everything under way to or from `id` is lost.
    fn drop_all_of(&mut self, id: u64) {
        self.wire.retain(|&(from, to, _)| from != id && to != id);
    }

    /// These servers elect `id`. Their timers run while they hear nobody, and only `id` asks.
    fn elect(&mut self, id: u64, by: &[u64]) {
        for &other in by {
            if other != id {
                self.tick(other, WINDOW);
            }
        }
        self.wire
            .retain(|(from, _, _)| *from == id || !by.contains(from));
        for _ in 0..100 {
            self.tick(id, 1);
            self.settle(by);
            if self.leads(id) {
                return;
            }
        }
        panic!("server {id} was not elected by {by:?}\n{}", self.show());
    }

    /// These servers give `id` their votes, and nothing that it sends as a leader arrives.
    fn elect_by_votes_alone(&mut self, id: u64, by: &[u64]) {
        for &other in by {
            self.tick(other, WINDOW);
        }
        self.wire.retain(|(from, _, _)| !by.contains(from));
        for _ in 0..100 {
            self.tick(id, 1);
            self.settle_where(|from, to, message| {
                let between = (from == id && by.contains(&to)) || (to == id && by.contains(&from));
                between && election(message)
            });
            if self.leads(id) {
                return;
            }
        }
        panic!("server {id} was not elected by {by:?}\n{}", self.show());
    }

    /// A group whose first voter leads, with a no-op and a write committed everywhere.
    fn begin(voters: &[u64], spares: &[u64], variants: Variants) -> Self {
        let mut group = Self::new(voters, spares, variants);
        group.elect(voters[0], voters);
        group.propose(voters[0], "a");
        group.settle(voters);
        group.beat(voters[0], voters);
        assert_eq!(group.core(voters[0]).commit(), 2, "a no-op and a write");
        group
    }

    /// The leader hands over, which no timer waits for.
    fn hand_over(&mut self, from: u64, to: u64, among: &[u64]) {
        self.step(from, Input::Transfer(ServerId(to)));
        self.settle(among);
        assert!(self.leads(to), "server {to} took over\n{}", self.show());
        self.beat(to, among);
    }

    /// A change of the voters, from the request to the commit of the last configuration.
    fn change(&mut self, leader: u64, voters: &[u64], among: &[u64]) {
        self.step(leader, Input::Change(ids(voters)));
        for _ in 0..10 {
            self.settle(among);
            self.beat(leader, among);
        }
        assert!(self.has_changed_to(leader, voters), "{}", self.show());
    }

    /// Whether `id` holds these voters for good.
    fn has_changed_to(&self, id: u64, voters: &[u64]) -> bool {
        let core = self.core(id);
        core.membership() == &Configuration::of(&ids(voters)) && !core.changing()
    }

    /// A write proposed to `leader` commits among these servers, which hear nobody else for a
    /// long time, and `leader` keeps its office.
    fn goes_on(&mut self, leader: u64, among: &[u64]) -> bool {
        self.propose(leader, "c");
        self.pass(among, 30 * WINDOW);
        self.has_committed_all(leader)
    }

    /// These servers hear each other for a long time, and whoever leads them commits.
    fn comes_back(&mut self, among: &[u64]) -> bool {
        self.pass(among, 30 * WINDOW);
        let leader = among.iter().copied().find(|&id| self.leads(id));
        leader.is_some_and(|leader| self.goes_on(leader, among))
    }
}

/// Server 3 lost its store under leader 1 and holds the log again. Leader 1 has committed its
/// fence with server 2 and has told it so.
fn told_by_one(spares: &[u64]) -> Group {
    let mut group = Group::begin(&[1, 2, 3], spares, Variants::default());
    group.lose(3);
    for _ in 0..3 {
        group.beat(1, &[1, 2, 3]);
    }
    assert_eq!((group.fences(), group.words()), (1, 1));
    assert!(group.core(3).quarantined() && group.core(3).settled());
    assert_eq!(group.core(3).last_index(), group.core(1).last_index());
    assert!(group.has_committed_all(1));
    group
}

/// #348. Leader 1 appends `old`, and nobody gets it. Server 2 is elected in the next term
/// with server 3's vote, and commits its no-op at the same index with server 3's copy. Server
/// 3 loses its store. Leader 1, which nobody has told of the election, reaches it first.
fn the_issues_schedule(variants: Variants) -> Group {
    let mut group = Group::begin(&[1, 2, 3], &[], variants);
    group.propose(1, "old");
    group.drop_all_of(1);
    group.elect(2, &[2, 3]);
    group.beat(2, &[2, 3]);
    assert!(group.leads(1) && group.leads(2), "two leaders");
    assert!(group.has_committed_all(2), "with server 3's store");
    group.lose(3);
    for _ in 0..3 {
        group.beat(1, &[1, 3]);
    }
    group
}

/// The leader before D-212 re-seeds server 3 with its own log, counts it, and commits `old`
/// where server 2 has committed another entry. The correct one puts a fence behind the loss,
/// which it cannot commit without server 2. When all hear each other again server 2's log
/// stands.
#[test]
fn the_issues_schedule_commits_two_entries_at_one_index_without_the_fence() {
    let broken = the_issues_schedule(before());
    assert_eq!(
        broken.verdict().unwrap_err(),
        "index 3 is committed twice: 3:noop@2 by server 2 and 3:old@1 by server 1"
    );
    let seen = invariants::commit_majority(&broken.events, 3).unwrap_err();
    assert!(
        seen.contains("leader 1 committed index 3 of group"),
        "{seen}"
    );

    let mut group = the_issues_schedule(Variants::default());
    assert_eq!(group.core(1).commit(), 2, "{}", group.show());
    assert_eq!(group.fences(), 1);
    group.verdict().unwrap();
    assert!(group.comes_back(&[1, 2, 3]), "{}", group.show());
    group.verdict().unwrap();
}

/// The same under a leader that its own configuration leaves out. Leader 1 takes the group to
/// {2, 3, 4}, and nobody gets the entry that ends the change. Server 2 is elected in the next
/// term with server 3's vote, and commits its no-op at the same index with server 3's copy.
/// Server 3 loses its store, and leader 1 reaches it and server 4 first. Those two are a majority
/// of the voters that it has by now. It is none of them itself and leads until that entry is
/// committed, so it owes a fence as any other leader does.
#[test]
fn a_leader_that_its_configuration_leaves_out_puts_a_fence_behind_a_loss_too() {
    let last = |message: &Message| {
        matches!(message, Message::AppendEntries { entries, .. } if entries.iter().any(|entry| {
            matches!(&entry.payload, Payload::Config(voters) if voters.new_voters.is_none())
        }))
    };
    let run = |variants| {
        let mut group = Group::begin(&[1, 2, 3], &[4], variants);
        group.step(1, Input::Change(ids(&[2, 3, 4])));
        group.settle_where(|_, _, message| !last(message));
        group.drop_all_of(1);
        let voters = Configuration::of(&ids(&[2, 3, 4]));
        assert_eq!(group.core(1).membership(), &voters, "{}", group.show());
        let ends_at = group.core(1).last_index();
        assert_eq!(group.core(1).commit(), ends_at - 1, "{}", group.show());

        group.elect(2, &[2, 3]);
        group.beat(2, &[2, 3]);
        assert!(group.leads(1) && group.leads(2), "two leaders");
        assert!(group.core(2).commit() >= ends_at, "with server 3's store");
        group.lose(3);
        for _ in 0..3 {
            group.beat(1, &[1, 3, 4]);
        }
        (group, ends_at)
    };

    let (broken, ends_at) = run(before());
    let twice = broken.verdict().unwrap_err();
    let why = format!("index {ends_at} is committed twice: {ends_at}:noop@2 by server 2 and ");
    assert!(twice.starts_with(&why), "{twice}");

    let (mut group, ends_at) = run(Variants::default());
    assert_eq!(group.core(1).commit(), ends_at - 1, "{}", group.show());
    assert_eq!(group.fences(), 1);
    group.verdict().unwrap();
    assert!(group.comes_back(&[1, 2, 3, 4]), "{}", group.show());
    group.verdict().unwrap();
}

/// Whoever leads after the loss is settled counts the re-seeded follower at once. Server 2
/// takes over with server 1's vote, or server 1 restarts and is elected again with server 2's,
/// and the voter goes away for good before it hears the new leader. A leader that needed a
/// fence of its own could never commit it here.
#[test]
fn a_later_leader_goes_on_with_a_told_follower_alone() {
    let mut group = told_by_one(&[]);
    group.step(1, Input::Transfer(ServerId(2)));
    group.settle_where(|from, to, message| from != 3 && to != 3 && election(message));
    assert!(group.leads(2), "server 1 voted for it");
    group.drop_all_of(1);
    assert!(group.goes_on(2, &[2, 3]), "{}", group.show());
    assert_eq!(group.fences(), 1);
    group.verdict().unwrap();

    let mut group = told_by_one(&[]);
    group.restart(1);
    group.elect_by_votes_alone(1, &[2]);
    group.drop_all_of(2);
    assert!(group.goes_on(1, &[1, 3]), "{}", group.show());
    assert_eq!(group.fences(), 1);
    group.verdict().unwrap();
}

/// What the fence costs, first case: the third server goes away before the leader has heard
/// of the loss. The group waits for it. The leader before D-212 goes on, and in
/// [`the_issues_schedule`] it is wrong to.
#[test]
fn a_loss_while_the_third_server_is_away_waits_for_it() {
    let run = |variants| {
        let mut group = Group::begin(&[1, 2, 3], &[], variants);
        group.lose(3);
        let on = group.goes_on(1, &[1, 3]);
        (group, on)
    };
    let (mut group, on) = run(Variants::default());
    assert!(!on && !group.leads(1), "{}", group.show());
    assert_eq!(group.core(1).commit(), 2);
    assert!(group.comes_back(&[1, 2, 3]), "{}", group.show());
    group.verdict().unwrap();
    assert!(run(before()).1);
}

/// Second case: a store that was told is lost in its turn while the third server is away. The
/// leader that settled the first loss has its fence and goes on. One that took office since
/// has none, for the follower gave it no marked answer until now, and waits.
#[test]
fn the_next_loss_of_a_told_follower_waits_only_under_a_later_leader() {
    for took_over in [false, true] {
        let mut group = told_by_one(&[]);
        if took_over {
            group.hand_over(1, 2, &[1, 2, 3]);
            group.hand_over(2, 1, &[1, 2, 3]);
        }
        group.drop_all_of(2);
        assert!(group.goes_on(1, &[1, 3]), "{}", group.show());
        assert_eq!(group.fences(), 1);
        group.lose(3);
        assert_eq!(
            group.goes_on(1, &[1, 3]),
            !took_over,
            "took over: {took_over}\n{}",
            group.show()
        );
        assert_eq!(group.fences(), 1 + usize::from(took_over));
        assert!(group.comes_back(&[1, 2, 3]), "{}", group.show());
        group.verdict().unwrap();
    }
}

/// Third case: two of three stores. One after the other the group stands, for the first store
/// that is settled helps to commit the second fence. Both before either fence is committed,
/// and it stops for good: two of three votes may have elected somebody that nobody knows of.
#[test]
fn two_losses_stop_a_group_of_three_only_if_neither_is_settled() {
    let mut group = told_by_one(&[]);
    group.lose(2);
    for _ in 0..3 {
        group.beat(1, &[1, 2, 3]);
    }
    assert_eq!((group.fences(), group.words()), (2, 2));
    assert!(group.goes_on(1, &[1, 2, 3]), "{}", group.show());
    group.verdict().unwrap();

    let mut group = Group::begin(&[1, 2, 3], &[], Variants::default());
    group.lose(2);
    group.lose(3);
    assert!(!group.goes_on(1, &[1, 2, 3]));
    assert!(!group.comes_back(&[1, 2, 3]), "{}", group.show());
    assert_eq!(group.core(1).commit(), 2);
    group.verdict().unwrap();
}

/// The third case between the two: the fence of the first loss is committed, and the store has
/// no word of it when the second one is lost. The leader that committed it counts the first
/// store and goes on. A later leader finds both marks and no fence. It counts nobody, and the
/// group stops for good with every server up.
#[test]
fn between_the_commit_and_the_word_two_losses_stop_a_group_under_a_later_leader() {
    for took_over in [false, true] {
        let mut group = Group::begin(&[1, 2, 3], &[], Variants::default());
        group.lose(3);
        group.beat(1, &[1, 3]);
        group.settle(&[1, 2]);
        assert!(group.has_committed_all(1), "the fence is committed");
        assert_eq!((group.fences(), group.words()), (1, 0));
        group.wire.clear();
        if took_over {
            group.restart(1);
            group.elect_by_votes_alone(1, &[2]);
            group.wire.clear();
        }
        group.lose(2);
        let on = group.goes_on(1, &[1, 2, 3]) || group.comes_back(&[1, 2, 3]);
        assert_eq!(on, !took_over, "took over: {took_over}\n{}", group.show());
        assert_eq!(group.fences(), if took_over { 3 } else { 2 });
        group.verdict().unwrap();
    }
}

/// Fourth case: a group of two stops for good when one of the two loses its store. The other
/// never voted for anyone but itself, so no lost vote can elect a rival, and a rule that
/// counted half of an even set would go on. Every range has three voters (SHARD.md §5).
#[test]
fn a_group_of_two_stops_when_one_loses_its_store() {
    let run = |variants| {
        let mut group = Group::begin(&[1, 2], &[], variants);
        group.lose(2);
        let on = group.goes_on(1, &[1, 2]);
        (group, on)
    };
    let (group, on) = run(Variants::default());
    assert!(!on, "{}", group.show());
    group.verdict().unwrap();
    assert!(run(before()).1);
}

/// Fifth case: a joint configuration, {1, 2, 3} to {1, 2, 4}, whose arriving server loses its
/// store while server 2, which stays, is away. The new set then has one server that counts.
/// No write commits, the leader leaves office and nobody can take it: the range waits for
/// server 2, and the change with it, whether the leader appended the joint entry itself or an
/// older leader did. No lost vote can elect anybody without the old set, so a finer rule could
/// go on (D-212 says why it was not taken). A loss that the leader hears of before the joint
/// entry does not come to this
/// ([`a_later_leader_needs_no_fence_for_a_server_that_was_brought_in`]).
#[test]
fn a_joint_change_waits_for_an_absent_voter_when_the_arriving_one_loses_its_store() {
    let configures = |message: &Message| {
        matches!(message, Message::AppendEntries { entries, .. }
            if entries.iter().any(|entry| matches!(entry.payload, Payload::Config(_))))
    };
    let joint = |variants| {
        let mut group = Group::begin(&[1, 2, 3], &[4], variants);
        group.step(1, Input::Change(ids(&[1, 2, 4])));
        // Server 2 is away, and the joint entry does not reach server 4.
        group.settle_where(|from, to, message| {
            from != 2 && to != 2 && !(to == 4 && configures(message))
        });
        assert!(group.core(1).membership().new_voters.is_some());
        assert!(group.core(3).membership().new_voters.is_some());
        group.drop_all_of(2);
        group.drop_all_of(4);
        group
    };
    let done = |group: &Group| {
        [1, 2, 4]
            .iter()
            .any(|&id| group.has_changed_to(id, &[1, 2, 4]))
    };

    let waits = |mut group: Group| {
        group.lose(4);
        let known = group.committed.len();
        group.propose(1, "c");
        group.pass(&[1, 3, 4], 30 * WINDOW);
        assert_eq!(group.committed.len(), known, "{}", group.show());
        assert!(
            !done(&group) && [1, 3, 4].iter().all(|&id| !group.leads(id)),
            "{}",
            group.show()
        );
        group.pass(&[1, 2, 3, 4], 30 * WINDOW);
        assert!(done(&group), "{}", group.show());
        group.verdict().unwrap();
    };

    waits(joint(Variants::default()));

    // Leader 1 restarts, so the joint entry is an older leader's by the time of the loss.
    let mut older = joint(Variants::default());
    older.restart(1);
    older.elect_by_votes_alone(1, &[3, 4]);
    waits(older);

    let mut built = joint(before());
    built.lose(4);
    built.pass(&[1, 3, 4], 30 * WINDOW);
    assert!(done(&built), "{}", built.show());
    assert_eq!(built.twice, None);
}

/// Where the arriving server loses its store as a learner still, the voters in force settle
/// the loss, and only then is the joint entry in the log. The same change goes on with server 2
/// away.
#[test]
fn a_learners_loss_is_settled_before_it_is_a_voter() {
    let mut group = Group::begin(&[1, 2, 3], &[4], Variants::default());
    group.drop_all_of(2);
    group.step(1, Input::Change(ids(&[1, 2, 4])));
    assert!(group.core(1).membership().new_voters.is_none());
    group.drop_all_of(4);
    group.lose(4);
    group.pass(&[1, 3, 4], 10 * WINDOW);
    assert_eq!((group.fences(), group.words()), (1, 1), "{}", group.show());
    assert!(group.has_changed_to(1, &[1, 2, 4]), "{}", group.show());
    group.verdict().unwrap();
}

/// The learner may be quicker than its fence. Server 4 comes on a store that a re-seed built,
/// server 2 is away, and server 4 holds the whole log before server 3 has answered for the
/// fence. The joint entry waits for that answer. If it went in first, the fence would wait for
/// server 2, and the range with it, as in the fifth case.
#[test]
fn the_joint_entry_waits_for_a_learners_fence() {
    let mut group = Group::begin(&[1, 2, 3], &[4], Variants::default());
    group.lose(4);
    group.step(1, Input::Change(ids(&[1, 2, 4])));
    group.drop_all_of(2);
    group.settle(&[1, 4]);
    group.drop_all_of(2);
    assert_eq!(group.fences(), 1);
    assert_eq!(group.core(4).log(), group.core(1).log());
    assert!(
        group.core(1).membership().new_voters.is_none(),
        "{}",
        group.show()
    );
    group.pass(&[1, 3, 4], 10 * WINDOW);
    assert!(group.has_changed_to(1, &[1, 2, 4]), "{}", group.show());
    group.verdict().unwrap();
}

/// The same where server 2, which stays, is up and has lost its store as well. Servers 1 and 3
/// settle both losses while the voters are the old ones. If the joint entry went in first,
/// leader 1 alone would count of {1, 2, 4}, and the range would stand still for good with every
/// server up.
#[test]
fn a_change_settles_the_losses_of_a_voter_and_a_learner_among_the_old_voters() {
    let mut group = Group::begin(&[1, 2, 3], &[4], Variants::default());
    group.lose(2);
    group.lose(4);
    group.step(1, Input::Change(ids(&[1, 2, 4])));
    group.settle(&[1, 2, 4]);
    assert_eq!(group.fences(), 2);
    assert_eq!(group.core(4).log(), group.core(1).log());
    group.pass(&[1, 2, 3, 4], 10 * WINDOW);
    assert!(group.has_changed_to(1, &[1, 2, 4]), "{}", group.show());
    group.verdict().unwrap();
}

/// {1, 2, 3} to {1, 2, 4}, and server 4 comes on a store that a re-seed built. It holds the
/// whole log, and its answers reach leader 1 when servers 2 and 3 have committed the fence.
/// They have the mark still. The joint entry goes in once server 4 has the word, and reaches
/// servers 2 and 3.
fn brought_in_on_a_reseeded_store() -> Group {
    let mut group = Group::begin(&[1, 2, 3], &[4], Variants::default());
    let joint = |group: &Group, id: u64| group.core(id).membership().new_voters.is_some();
    group.lose(4);
    group.step(1, Input::Change(ids(&[1, 2, 4])));
    group.settle_where(|from, to, message| {
        let took = matches!(
            message,
            Message::AppendEntriesResponse { success: true, .. }
        );
        (from, to) == (1, 4) || ((from, to) == (4, 1) && !took)
    });
    assert_eq!(group.core(4).log(), group.core(1).log());
    group.settle(&[1, 2, 3]);
    assert!(group.has_committed_all(1), "the fence is committed");
    group.settle(&[1, 4]);
    assert!(!joint(&group, 1), "server 4 has not been told");
    group.beat(1, &[1, 4]);
    assert!(group.core(4).settled() && joint(&group, 1));
    group.settle_where(|from, to, _| from == 1 && (to == 2 || to == 3));
    group.wire.clear();
    assert!(joint(&group, 2) && joint(&group, 3), "{}", group.show());
    group
}

/// The joint entry waits for the word, and not only for the commit of the fence. A leader that
/// is elected later knows of no fence. If the arriving server still gave it the mark, it would
/// put one behind it with the new voters in force, and need the voter that stays. So a loss
/// that a leader heard of before its joint entry costs nothing after it, as long as the leader
/// does not take the server out and bring it in again: whoever leads, whether server 2 is away
/// or server 1 is, and where server 2 loses its store in its turn.
#[test]
fn a_later_leader_needs_no_fence_for_a_server_that_was_brought_in() {
    let mut group = brought_in_on_a_reseeded_store();
    group.restart(1);
    group.elect_by_votes_alone(1, &[2, 3]);
    group.drop_all_of(2);
    assert!(group.goes_on(1, &[1, 3, 4]), "{}", group.show());
    assert_eq!(group.fences(), 1);
    group.verdict().unwrap();

    let mut group = brought_in_on_a_reseeded_store();
    group.step(1, Input::Transfer(ServerId(2)));
    group.clock += TICK * HEARTBEAT;
    group.tick(1, HEARTBEAT);
    group.settle_where(|from, to, message| {
        let leads = from == 2 && matches!(message, Message::AppendEntries { .. });
        from != 4 && to != 4 && !leads
    });
    assert!(group.leads(2), "server 2 took over\n{}", group.show());
    group.drop_all_of(1);
    assert!(group.goes_on(2, &[2, 3, 4]), "{}", group.show());
    assert_eq!(group.fences(), 1);
    group.verdict().unwrap();

    let mut group = brought_in_on_a_reseeded_store();
    group.restart(1);
    group.elect_by_votes_alone(1, &[2, 3]);
    group.wire.clear();
    group.lose(2);
    assert!(group.goes_on(1, &[1, 2, 3, 4]), "{}", group.show());
    assert_eq!(group.fences(), 2);
    group.verdict().unwrap();
}

/// An answer without the mark says that the store which gave it has the word. It does not say
/// that the server still runs on that store. Server 4 is told, its answer is late, and it loses
/// the store. The next store answers an append from before the word, with the mark, and leader 1
/// has that answer first. The late one then brings no joint entry, not even when it comes twice:
/// it does not reach the no-op that leader 1 appends on it, and the next store has to be told
/// first.
#[test]
fn a_late_answer_of_a_learners_lost_store_brings_no_joint_entry() {
    let mut group = Group::begin(&[1, 2, 3], &[4], Variants::default());
    let to_server_4 = |from: u64, to: u64, _: &Message| (from, to) == (1, 4);
    let to_leader_1 = |from: u64, to: u64, _: &Message| (from, to) == (4, 1);
    group.lose(4);
    group.step(1, Input::Change(ids(&[1, 2, 4])));
    group.settle(&[1, 4]);
    group.clock += TICK * HEARTBEAT;
    group.tick(1, HEARTBEAT);
    let without_the_word = group.hold(1, 4);
    group.settle(&[1, 2, 3]);
    assert!(group.has_committed_all(1), "the fence is committed");
    group.clock += TICK * HEARTBEAT;
    group.tick(1, HEARTBEAT);
    group.settle_where(to_server_4);
    assert!(group.core(4).settled());
    let late = group.hold(4, 1);
    assert_eq!((without_the_word.len(), late.len()), (1, 1));

    group.lose(4);
    group.wire = without_the_word;
    group.settle_where(to_server_4);
    group.settle_where(to_leader_1);
    let twice = [late.clone(), late].concat();
    let next = std::mem::replace(&mut group.wire, twice);
    group.settle_where(to_leader_1);
    assert!(!group.core(4).settled());
    assert!(
        group.core(1).membership().new_voters.is_none(),
        "{}",
        group.show()
    );
    group.verdict().unwrap();

    group.wire.extend(next);
    group.pass(&[1, 2, 3, 4], 10 * WINDOW);
    assert_eq!((group.fences(), group.words()), (1, 2));
    assert!(group.has_changed_to(1, &[1, 2, 4]), "{}", group.show());
    group.verdict().unwrap();
}

/// A change to fewer voters, beside the open fence of a voter that stays. The joint entry waits
/// for that fence, though nobody has to catch up, and the voters before the change settle the
/// loss. So the group goes on. The leader before D-231 put the entry in at once. The fence then
/// needs a majority of the new voters as well, and where too few of them count that group stops
/// for good with every server up. A change to as many voters has enough that count under either
/// leader, where only a minority lost a store.
// D-231
#[test]
fn a_change_to_fewer_voters_waits_for_the_open_fence_of_a_voter_that_stays() {
    // The voters before the change and after it, and those whose store is lost.
    type Case = [&'static [u64]; 3];
    let run = |variants, [from, to, lost]: Case| {
        let arriving: Vec<u64> = to.iter().copied().filter(|id| !from.contains(id)).collect();
        let mut group = Group::begin(from, &arriving, variants);
        for &id in lost {
            group.lose(id);
        }
        // Leader 1 hears of the losses, and then of those alone that arrive.
        group.beat(1, &[&[1][..], lost].concat());
        group.step(1, Input::Change(ids(to)));
        group.beat(1, &[&[1][..], &arriving].concat());
        let joint = group.core(1).membership().new_voters.is_some();
        assert_eq!(
            joint,
            variants != Variants::default(),
            "{from:?} to {to:?}\n{}",
            group.show()
        );
        let all = [from, &arriving].concat();
        let on = group.goes_on(1, &all) || group.comes_back(&all);
        (group, on)
    };
    let fewer: [Case; 3] = [
        [&[1, 2, 3], &[1, 3], &[3]],
        [&[1, 2, 3, 4, 5], &[1, 2, 3], &[2, 3]],
        [&[1, 2, 3, 4, 5], &[1, 2, 3, 6], &[2, 3]],
    ];
    for case in fewer {
        let (group, on) = run(Variants::default(), case);
        assert!(on, "{case:?}\n{}", group.show());
        group.verdict().unwrap();
        let (group, on) = run(beside_a_fence(), case);
        assert!(!on, "{case:?}\n{}", group.show());
        let why = group.verdict().unwrap_err();
        assert!(why.starts_with("a hasty joint entry: server 1"), "{why}");
        assert!(run(before(), case).1, "{case:?}");
    }
    let as_many: [Case; 2] = [
        [&[1, 2, 3], &[1, 3, 4], &[3]],
        [&[1, 2, 3, 4, 5], &[1, 2, 3, 6, 7], &[2, 3]],
    ];
    for case in as_many {
        let (group, on) = run(Variants::default(), case);
        assert!(on, "{case:?}\n{}", group.show());
        group.verdict().unwrap();
        assert!(run(beside_a_fence(), case).1, "{case:?}");
    }
}

/// A move takes {1, 2, 3} to {1, 2, 4} while server 3 is away. Server 2 has lost its store, so
/// leader 1 has a fence for it that is not committed. Server 4 catches up and then loses its
/// store too, and leader 1 hears of that before server 3 is back. The joint entry waits for
/// server 2's fence, so servers 1 and 3 settle both losses. Under the leader before D-231 the
/// entry was in force by then. Of {1, 2, 4} server 1 alone counts, and the group stops for good
/// with every server up.
// D-231
#[test]
fn two_losses_while_the_third_server_is_away_are_settled_before_the_joint_entry() {
    let run = |variants| {
        let mut group = Group::begin(&[1, 2, 3], &[4], variants);
        group.lose(2);
        group.beat(1, &[1, 2]);
        assert_eq!(group.fences(), 1);
        group.step(1, Input::Change(ids(&[1, 2, 4])));
        group.settle(&[1, 2, 4]);
        assert_eq!(group.core(4).log(), group.core(1).log());
        let joint = group.core(1).membership().new_voters.is_some();
        group.drop_all_of(4);
        group.lose(4);
        group.beat(1, &[1, 2, 4]);
        assert_eq!(group.fences(), 2, "{}", group.show());
        let all = [1, 2, 3, 4];
        let on = group.goes_on(1, &all) || group.comes_back(&all);
        (group, joint, on)
    };
    let (group, joint, on) = run(Variants::default());
    assert!(!joint && on, "{}", group.show());
    assert!(group.has_changed_to(1, &[1, 2, 4]), "{}", group.show());
    group.verdict().unwrap();
    let (group, joint, on) = run(beside_a_fence());
    assert!(joint && !on, "{}", group.show());
}

/// A leader without a lease serves a read on the answer that confirms it, and a rejection is
/// such an answer. Server 3 is away, and server 2 lacks entries that leader 1 sent it. First the
/// heartbeat that the read brings about is the one append that server 2 rejects. Then an append
/// from before the read is rejected before it, so leader 1 has a probe out by the time that the
/// heartbeat's rejection comes, and takes nothing of the log from that one. The read is served
/// on it all the same. The leader before D-231 keeps it until the next success.
// D-231
#[test]
fn a_rejection_that_confirms_a_read_serves_it() {
    for probing in [false, true] {
        let run = |variants| {
            let mut group = Group::begin(&[1, 2, 3], &[], variants);
            group.propose(1, "b");
            group.wire.clear();
            group.propose(1, "c");
            group.drop_all_of(3);
            if !probing {
                group.wire.clear();
            }
            // No answer came for longer than a lease lasts.
            group.clock += 3 * WINDOW * TICK;
            group.read(1);
            assert!(group.served.is_empty(), "no lease holds");
            group.drop_all_of(3);
            group.settle_where(|from, to, _| (from, to) == (1, 2));
            let answers = group.hold(2, 1);
            assert_eq!(answers.len(), if probing { 2 } else { 1 });
            for (from, to, message) in answers {
                assert!(matches!(
                    message,
                    Message::AppendEntriesResponse { success: false, .. }
                ));
                assert!(group.served.is_empty(), "nothing has confirmed it");
                group.deliver(from, to, message);
            }
            group
        };
        let group = run(Variants::default());
        let served: Vec<_> = group.served.iter().map(|s| (s.index, s.lease)).collect();
        assert_eq!(served, [(2, false)], "probing: {probing}");
        group.verdict().unwrap();

        let mut group = run(Variants::of(&[Variant::ConfirmedReadWaitsForSuccess]));
        assert!(group.served.is_empty(), "probing: {probing}");
        let why = group.verdict().unwrap_err();
        assert!(why.starts_with("a confirmed read waits: server 1"), "{why}");
        group.settle(&[1, 2]);
        assert_eq!(group.served.len(), 1, "a success came");
    }
}

/// What it costs that a leader remembers no fence for a server that it brings back. Server 3 has
/// lost its store, and leader 1 has settled the loss and told it so. Leader 1 then takes it out
/// and brings it in again, all in one term, and one answer with the mark from before the word is
/// under way all that time. If it arrives before the joint entry that brings server 3 back, that
/// entry waits for one more fence, which the voters in force commit. If it arrives later, the
/// fence stands behind a server that has been told, and it needs server 2. The group waits for
/// server 2 if that is away, and stops for good with every server up if server 2 loses its store
/// as well. No range comes to this: a replica that comes back gives the mark again.
#[test]
fn a_late_mark_of_a_server_that_was_brought_back_may_stop_the_group() {
    for arrives in ["never", "before the joint entry", "after it"] {
        for loses in [false, true] {
            let mut group = Group::begin(&[1, 2, 3], &[4], Variants::default());
            group.lose(3);
            group.clock += TICK * HEARTBEAT;
            group.tick(1, HEARTBEAT);
            group.settle_where(|from, to, _| (from, to) == (1, 3));
            let late = group.hold(3, 1);
            for _ in 0..4 {
                group.beat(1, &[1, 2, 3]);
            }
            assert_eq!((late.len(), group.fences(), group.words()), (1, 1, 1));
            group.change(1, &[1, 2, 4], &[1, 2, 3, 4]);

            let arrive = |group: &mut Group| {
                for (from, to, message) in late.clone() {
                    group.deliver(from, to, message);
                }
            };
            if arrives == "before the joint entry" {
                group.step(1, Input::Change(ids(&[1, 2, 3])));
                arrive(&mut group);
            }
            // Server 2 hears nothing of the second change.
            group.change(1, &[1, 2, 3], &[1, 3, 4]);
            group.drop_all_of(2);
            if arrives == "after it" {
                arrive(&mut group);
            }
            assert_eq!(group.core(1).term(), 1, "one term");
            let fences = if arrives == "never" { 1 } else { 2 };
            assert_eq!(group.fences(), fences, "{}", group.show());

            let goes_on = arrives != "after it";
            let case = format!("the answer arrives {arrives}, server 2 loses its store: {loses}");
            if loses {
                group.lose(2);
                let on = group.comes_back(&[1, 2, 3, 4]);
                assert_eq!(on, goes_on, "{case}\n{}", group.show());
            } else {
                let on = group.goes_on(1, &[1, 3, 4]);
                assert_eq!(on, goes_on, "{case}\n{}", group.show());
                assert!(group.comes_back(&[1, 2, 3, 4]), "{case}\n{}", group.show());
            }
            group.verdict().unwrap();
        }
    }
}

/// A restart keeps the word, and a later leader raises no fence. The next loss begins without
/// it, and the next answer raises one.
#[test]
fn the_word_outlives_a_restart_and_not_the_store() {
    let mut group = told_by_one(&[]);
    group.restart(3);
    assert!(group.core(3).settled() && group.core(3).quarantined());
    group.hand_over(1, 2, &[1, 2, 3]);
    group.beat(2, &[1, 2, 3]);
    assert_eq!((group.fences(), group.words()), (1, 1));
    group.lose(3);
    assert!(!group.core(3).settled());
    for _ in 0..3 {
        group.beat(2, &[1, 2, 3]);
    }
    assert_eq!((group.fences(), group.words()), (2, 2));
    assert!(group.core(3).settled());
    group.verdict().unwrap();
}

/// A crash before the word's batch is durable takes the word, and the mark is back. The leader
/// that said it says it again and needs no other fence. A leader that takes office in between
/// appends one more. Either way the store is told in the end.
#[test]
fn a_crash_that_takes_the_word_brings_the_mark_back() {
    for took_over in [false, true] {
        let mut group = Group::begin(&[1, 2, 3], &[], Variants::default());
        group.lose(3);
        // Leader 1 hears of the loss and fills server 3, and commits its fence with server 2.
        group.beat(1, &[1, 3]);
        assert_eq!(group.fences(), 1);
        group.settle(&[1, 2]);
        assert!(group.has_committed_all(1));
        group.crashes = Some(3);
        group.beat(1, &[1, 3]);
        assert_eq!(group.crashes, None, "the append with the word was taken");
        assert!(!group.stores[&3].settled && !group.core(3).settled());
        assert_eq!(group.words(), 0);
        let leader = if took_over {
            group.drop_all_of(3);
            group.step(1, Input::Transfer(ServerId(2)));
            group.settle(&[1, 2]);
            assert!(group.leads(2));
            2
        } else {
            1
        };
        for _ in 0..3 {
            group.beat(leader, &[1, 2, 3]);
        }
        assert_eq!(
            (group.fences(), group.words()),
            (1 + usize::from(took_over), 1)
        );
        assert!(group.stores[&3].settled, "{}", group.show());
        group.verdict().unwrap();
    }
}

/// Five servers. Server 4 asks for votes in term 3 and gets the one of server 5's first
/// store. That store is lost, and server 1, still in office in term 1, hears of it first. It
/// is elected again in term 2 by servers 2 and 3, and gives servers 2 and 5 its log. Then
/// server 3's vote makes server 4 the leader of term 3.
fn a_rival_of_a_higher_term_holds_the_lost_vote(variants: Variants) -> Group {
    let all = [1, 2, 3, 4, 5];
    let mut group = Group::begin(&all, &[], variants);
    assert_eq!(group.core(5).commit(), 2);
    group.wire.clear();

    // Server 4 asks in vain in term 2, and in term 3 server 5 votes for it.
    group.tick(3, WINDOW);
    group.tick(5, WINDOW);
    group.wire.clear();
    let first = group.core(4).term();
    let pre_vote = |message: &Message| {
        matches!(
            message,
            Message::PreVote { .. } | Message::PreVoteResponse { .. }
        )
    };
    let asks = |message: &Message| matches!(message, Message::RequestVote { .. });
    for _ in 0..40 * WINDOW {
        if group.core(4).term() == first + 2 {
            break;
        }
        group.wire.retain(|(_, _, message)| !asks(message));
        group.tick(4, 1);
        group.settle_where(|from, to, message| {
            pre_vote(message) && ((from == 4 && [3, 5].contains(&to)) || (to == 4 && from != 1))
        });
    }
    assert_eq!(group.core(4).term(), first + 2, "server 4 asks in term 3");
    group.settle_where(|from, to, message| {
        (asks(message) && from == 4 && to == 5)
            || (from == 5 && matches!(message, Message::RequestVoteResponse { .. }))
    });
    assert_eq!(group.core(5).vote(), Some(ServerId(4)));
    // Its request to server 3 is late, and the two others are lost.
    let late: Vec<_> = group
        .wire
        .iter()
        .filter(|(from, to, message)| *from == 4 && *to == 3 && asks(message))
        .cloned()
        .collect();
    assert_eq!(late.len(), 1);
    group.wire.clear();

    // Server 5 loses its store, and server 1 hears of it.
    group.lose(5);
    assert!(group.leads(1));
    for _ in 0..3 {
        group.beat(1, &[1, 5]);
    }
    group.wire.clear();

    // Server 1 hears nobody else, leaves office, and is elected again.
    group.tick(1, 2 * WINDOW);
    assert!(!group.leads(1));
    group.elect_by_votes_alone(1, &[2, 3]);
    assert_eq!(group.core(1).term(), first + 1);
    group.settle(&[1, 2]);
    group.beat(1, &[1, 2, 5]);
    group.beat(1, &[1, 2, 5]);
    group.wire.clear();

    // The late request arrives.
    group.wire = late;
    group.settle_where(|_, _, message| election(message));
    assert!(group.leads(4), "server 3's vote elects it");
    group.settle(&[3, 4, 5]);
    group.beat(4, &[3, 4, 5]);
    group
}

/// The word goes out once the fence is committed. A leader that says it at once takes the
/// mark off server 5 while server 4 can still win with the vote of its lost store. Server 1
/// then counts server 5 in term 2 with no fence, and server 4 commits another entry at the
/// same index in term 3. The trace check sees it at server 1's commit.
#[test]
fn a_follower_told_before_its_fence_is_committed_is_counted_too_early() {
    let early = Variants::of(&[Variant::ReseededToldAtOnce]);
    let broken = a_rival_of_a_higher_term_holds_the_lost_vote(early);
    let twice = broken.verdict().unwrap_err();
    assert!(twice.contains("is committed twice"), "{twice}");
    let seen = invariants::commit_majority(&broken.events, 5).unwrap_err();
    assert!(seen.contains("leader 1 committed index"), "{seen}");

    let mut group = a_rival_of_a_higher_term_holds_the_lost_vote(Variants::default());
    assert!(group.comes_back(&[1, 2, 3, 4, 5]), "{}", group.show());
    group.verdict().unwrap();
}

/// Server 4 loses an empty store before any group knows it, joins, and loses the store that
/// the re-seed built. None of its stores ever voted, so one fence serves for both losses, and
/// the trace check asks for no second one.
#[test]
fn a_server_that_lost_its_store_before_it_joined_needs_one_fence() {
    let mut group = Group::begin(&[1, 2, 3], &[4], Variants::default());
    group.lose(4);
    group.change(1, &[1, 2, 4], &[1, 2, 3, 4]);
    group.beat(1, &[1, 2, 4]);
    group.lose(4);
    group.drop_all_of(2);
    assert!(group.goes_on(1, &[1, 4]), "{}", group.show());
    assert_eq!(group.fences(), 1);
    group.verdict().unwrap();
}

/// A store with an empty log can have voted. Server 3 has heard nothing of leader 1, votes for
/// server 2 and loses its store. The leader before D-212 commits through the next one. Two
/// leaders are in office then, and the trace holds no entry of the lost store that would
/// remind the check of the vote: it looks at the vote.
#[test]
fn the_vote_of_an_empty_store_is_lost_with_it() {
    let run = |variants| {
        let mut group = Group::new(&[1, 2, 3], &[], variants);
        group.elect(1, &[1, 2]);
        group.propose(1, "a");
        group.settle(&[1, 2]);
        group.beat(1, &[1, 2]);
        group.propose(1, "old");
        group.wire.clear();
        group.elect_by_votes_alone(2, &[3]);
        group.wire.clear();
        assert_eq!(group.core(3).vote(), Some(ServerId(2)));
        assert_eq!(group.core(3).last_index(), 0, "it voted and holds nothing");
        group.lose(3);
        for _ in 0..3 {
            group.beat(1, &[1, 3]);
        }
        assert!(group.leads(1) && group.leads(2), "two leaders");
        group
    };
    let broken = run(before());
    assert!(broken.has_committed_all(1));
    let seen = invariants::commit_majority(&broken.events, 3).unwrap_err();
    assert!(seen.contains("leader 1 committed index 3"), "{seen}");

    let group = run(Variants::default());
    assert_eq!(group.core(1).commit(), 2);
    group.verdict().unwrap();
}

/// A leader remembers no fence over a change of the voters, and none over its term. Server 3
/// is settled, removed, and added again on a disk that somebody emptied. It votes there, as
/// any new server does, and loses that store too. A leader that took its old fence for this
/// loss would commit beside server 2. The texts forbid this (a server whose disk was emptied
/// comes back under a new id), because plain Raft breaks on it in other ways; the rule adds
/// none of its own.
#[test]
fn no_fence_is_remembered_over_a_change_of_the_voters_or_a_term() {
    for same_term in [true, false] {
        let mut group = told_by_one(&[4]);
        let changes = if same_term {
            1
        } else {
            group.hand_over(1, 2, &[1, 2, 3]);
            2
        };
        group.change(changes, &[1, 2, 4], &[1, 2, 3, 4]);
        group.drop_all_of(3);
        group.wipe(3);
        group.change(changes, &[1, 2, 3], &[1, 2, 3, 4]);
        assert!(!group.core(3).quarantined(), "a new server votes");
        if !same_term {
            group.hand_over(2, 1, &[1, 2, 3]);
        }
        group.propose(1, "old");
        group.drop_all_of(1);
        group.elect(2, &[2, 3]);
        group.beat(2, &[2, 3]);
        assert!(group.leads(1) && group.has_committed_all(2));
        group.lose(3);
        for _ in 0..3 {
            group.beat(1, &[1, 3]);
        }
        assert!(!group.has_committed_all(1), "{}", group.show());
        assert_eq!(group.fences(), 2, "in one term: {same_term}");
        assert_eq!(group.twice, None);
    }
}

/// What the harness itself rests on: a crash before a batch leaves the store as it was, and
/// nothing of the step left the server.
#[test]
fn a_crash_before_a_batch_undoes_the_step() {
    let mut group = Group::begin(&[1, 2, 3], &[], Variants::default());
    group.crashes = Some(1);
    let events = group.events.len();
    group.propose(1, "never");
    assert!(!group.leads(1) && group.crashes.is_none());
    assert_eq!(group.core(1).last_index(), 2);
    assert!(group.wire.is_empty());
    let traced = &group.events[events..];
    assert!(
        !traced
            .iter()
            .any(|event| matches!(event, TraceEvent::RaftAppend { .. })),
        "{traced:?}"
    );
    assert!(group.comes_back(&[1, 2, 3]), "{}", group.show());
    group.verdict().unwrap();
}

/// What the harness would say of a joint entry by which leader 1 of {1, 2, 3} brings in server 4
/// for server 3 at this moment ([`Group::look_at_a_joint_entry`]).
fn hasty(group: &mut Group) -> Option<String> {
    let joint = TraceEvent::RaftConfig {
        server: 1,
        range: 0,
        index: 0,
        old: vec![1, 2, 3],
        new: vec![1, 2, 4],
        joint: true,
        learners: Vec::new(),
    };
    group.look_at_a_joint_entry(1, &joint);
    group.hasty.take()
}

/// What each run is asked of a joint entry, by hand, since the correct leader makes no hasty
/// one. Server 4 has given leader 1 the mark. An entry that brings it in is hasty while its
/// fence is open, hasty still when the fence is committed and server 4 has not been told, and
/// none once it has been.
// D-212
#[test]
fn a_joint_entry_before_the_fence_or_the_word_is_a_hasty_one() {
    let mut group = Group::begin(&[1, 2, 3], &[4], Variants::default());
    group.lose(4);
    assert_eq!(hasty(&mut group), None, "leader 1 has heard of no loss");
    group.step(1, Input::Change(ids(&[1, 2, 4])));
    group.settle(&[1, 4]);
    let why = hasty(&mut group).expect("the fence is open");
    assert!(
        why.ends_with("and its fence behind server 4 at 4 is not committed"),
        "{why}"
    );
    group.settle(&[1, 2, 3]);
    assert_eq!(group.core(1).commit(), 4, "{}", group.show());
    let why = hasty(&mut group).expect("server 4 was not told");
    assert!(
        why.ends_with("server 4 has not been told that its loss is settled"),
        "{why}"
    );
    group.beat(1, &[1, 2, 3, 4]);
    assert!(group.core(4).settled(), "{}", group.show());
    assert_eq!(hasty(&mut group), None);
    group.verdict().unwrap();
}

/// The harness holds no mark against a leader that takes nothing from the answer which carries
/// it. Server 4 runs on a rebuilt store and is to come in for server 3. The first append to it
/// is late. Leader 1 starts again meanwhile, is elected in the next term, and is asked for the
/// same change. Server 4 hears of that term, and its answer is lost. Then the late append comes.
/// Server 4 refuses it, with its present term and the mark. That answers an append of an earlier
/// office, so leader 1 takes nothing from it and puts no fence. The next answer is one to this
/// office. Leader 1 hears the mark in it, and from then on it owes a fence.
// D-212, D-215
#[test]
fn a_mark_in_an_answer_to_an_earlier_office_is_not_held_against_the_leader() {
    let to_server_4 = |from: u64, to: u64, _: &Message| (from, to) == (1, 4);
    let to_leader_1 = |from: u64, to: u64, _: &Message| (from, to) == (4, 1);
    let mut group = Group::begin(&[1, 2, 3], &[4], Variants::default());
    group.lose(4);
    group.step(1, Input::Change(ids(&[1, 2, 4])));
    let late = group.hold(1, 4);
    group.settle(&[1, 2, 3]);
    group.restart(1);
    group.elect(1, &[1, 2, 3]);
    group.beat(1, &[1, 2, 3]);
    group.step(1, Input::Change(ids(&[1, 2, 4])));
    group.settle_where(to_server_4);
    let lost = group.hold(4, 1);
    assert_eq!((late.len(), lost.len()), (1, 1));
    assert_eq!([1, 4].map(|id| group.core(id).term()), [2, 2]);

    group.wire.extend(late);
    group.settle_where(to_server_4);
    let answers = group.hold(4, 1);
    let [(_, _, answer)] = &answers[..] else {
        panic!("one append was late: {answers:?}");
    };
    assert!(answer.answers_an_earlier_term(), "{answer:?}");
    assert!(
        matches!(
            answer,
            Message::AppendEntriesResponse {
                term: 2,
                reseeded: true,
                ..
            }
        ),
        "{answer:?}"
    );
    group.wire.extend(answers);
    group.settle_where(to_leader_1);
    assert_eq!(group.fences(), 0, "leader 1 takes nothing from it");
    assert_eq!(hasty(&mut group), None, "it has heard of no loss");

    group.beat(1, &[1, 4]);
    assert_eq!(group.fences(), 1, "{}", group.show());
    let why = hasty(&mut group).expect("the fence is open");
    assert!(why.ends_with("is not committed"), "{why}");
    group.pass(&[1, 2, 3, 4], 10 * WINDOW);
    assert!(group.has_changed_to(1, &[1, 2, 4]), "{}", group.show());
    assert_eq!((group.fences(), group.words()), (1, 1));
    group.verdict().unwrap();
}

/// A message on its way: from whom, to whom, and what it says.
type Late = (u64, u64, Message);

/// Leader 1 takes server 4 in for server 3. Server 4 runs on a rebuilt store. The fence behind
/// that loss is committed and server 4 has been told. Its answers since then are on the way.
fn joining_on_a_told_store(variants: Variants) -> (Group, Vec<Late>) {
    let mut group = Group::begin(&[1, 2, 3], &[4], variants);
    group.lose(4);
    group.step(1, Input::Change(ids(&[1, 2, 4])));
    let without_the_mark = |from: u64, message: &Message| {
        from == 4
            && matches!(
                message,
                Message::AppendEntriesResponse {
                    reseeded: false,
                    ..
                }
            )
    };
    for _ in 0..5 {
        group.settle_where(|from, _, message| !without_the_mark(from, message));
        if group.core(4).settled() {
            break;
        }
        group.clock += TICK * HEARTBEAT;
        group.tick(1, HEARTBEAT);
    }
    assert!(group.core(4).settled(), "{}", group.show());
    let answers = group.hold(4, 1);
    assert!(!answers.is_empty(), "{}", group.show());
    (group, answers)
}

/// The end of the two tests below. Server 4 has lost the store that took `leader`'s round, and
/// its next one has been told before its first answer. `leader` hears that answer and then
/// `late`, one of the lost store. The late answer ends no round, and server 4 joins once it holds
/// the log. Under the leader before D-231 it ends the round, which runs to `target`. The joint
/// entry then names a server that holds nothing, and commits. No entry is lost by that, and check
/// 13 names the joint entry. It ends the round under the leader that ignores a new store too, which
/// never says that it has heard one. Check 13 names that one by the answer that was delivered.
// D-237: by the answers that were delivered.
fn an_empty_server_may_join(
    group: &mut Group,
    leader: u64,
    voters: &[u64],
    target: u64,
    late: Vec<Late>,
) {
    let to_leader = |from: u64, to: u64, _: &Message| (from, to) == (4, leader);
    let heard_from = group.events.len();
    let core = group.core(4);
    assert!(core.settled() && core.last_index() == 0, "{}", group.show());
    group.settle_where(to_leader);
    let resets = |event: &&TraceEvent| {
        matches!(
            event,
            TraceEvent::RaftProgressReset { server, follower: 4, .. } if *server == leader
        )
    };
    let says_so = group.variants != ignores_a_new_store();
    let resets = group.events[heard_from..].iter().filter(resets).count();
    assert_eq!(resets, usize::from(says_so));
    // What would fill the next store arrives after the change.
    group.hold(leader, 4);
    let joint = |group: &Group| group.core(leader).membership().new_voters.is_some();
    assert!(!joint(group), "{}", group.show());

    group.wire.extend(late);
    group.settle_where(to_leader);
    if group.variants == Variants::default() {
        assert!(!joint(group), "{}", group.show());
        group.pass(&[1, 2, 3, 4], 10 * WINDOW);
        assert!(group.has_changed_to(leader, voters), "{}", group.show());
        assert_eq!(group.core(4).last_index(), group.core(leader).last_index());
        return group.verdict().unwrap();
    }
    assert!(joint(group), "{}", group.show());
    group.hold(leader, 4);
    let others: Vec<u64> = voters.iter().copied().filter(|id| *id != 4).collect();
    group.settle(&others);
    assert!(group.has_changed_to(leader, voters), "{}", group.show());
    assert!(group.has_committed_all(leader), "{}", group.show());
    assert_eq!(group.core(4).last_index(), 0, "server 4 holds nothing");
    let why = if says_so {
        format!("before the learner's log reached its round target {target}")
    } else {
        format!(
            "though it had the learner's answer that the store which reached its round target \
             {target} was gone"
        )
    };
    let said = group.verdict().unwrap_err();
    assert!(said.ends_with(&why), "{said}");
}

/// One fence serves for every later loss of a server in its leader's term, so the leader goes on
/// saying the word. Server 4 joins and loses its store again, and the heartbeat that its next
/// store answers first has told it already. That answer has no mark. Its store is another one than
/// the leader heard before, so the leader takes the open round back all the same, and a late
/// answer of the lost store ends none.
// D-212, D-216, D-231
#[test]
fn a_store_told_before_its_first_answer_ends_no_round_of_the_lost_one() {
    for variants in [
        Variants::default(),
        keeps_the_round(),
        ignores_a_new_store(),
    ] {
        told_before_its_first_answer(variants);
    }
}

fn told_before_its_first_answer(variants: Variants) {
    let (mut group, answers) = joining_on_a_told_store(variants);
    // At the first answer without the mark the leader appends one more no-op, and the round is
    // to end there.
    group.wire.push(answers[0].clone());
    group.settle_where(|from, to, _| (from, to) == (4, 1));
    let target = group.core(1).last_index();
    group.settle_where(|from, to, _| (from, to) == (1, 4));
    assert_eq!(group.core(4).last_index(), target, "{}", group.show());
    let late = group.hold(4, 1);
    group.settle(&[1, 2, 3]);

    group.lose(4);
    group.clock += TICK * HEARTBEAT;
    group.tick(1, HEARTBEAT);
    group.settle_where(|from, to, _| (from, to) == (1, 4));
    an_empty_server_may_join(&mut group, 1, &[1, 2, 4], target, late);
}

/// The same, told by a leader that has been replaced and has not heard of it. Server 1 has
/// committed the fence behind server 4's first loss. Server 2 takes over from it and takes server
/// 4 in for server 1. Server 4 takes the round's no-op, loses its store, and hears a heartbeat of
/// server 1 before one of server 2.
// D-212, D-216, D-231
#[test]
fn a_store_told_by_a_replaced_leader_ends_no_round_of_the_lost_one() {
    for variants in [
        Variants::default(),
        keeps_the_round(),
        ignores_a_new_store(),
    ] {
        told_by_a_replaced_leader(variants);
    }
}

fn told_by_a_replaced_leader(variants: Variants) {
    let (mut group, _) = joining_on_a_told_store(variants);
    group.settle(&[1, 2, 3]);
    group.step(1, Input::Transfer(ServerId(2)));
    group.settle_where(|from, to, message| {
        (from, to) == (1, 2) && matches!(message, Message::TimeoutNow { .. })
    });
    group.wire.retain(|(from, _, _)| *from != 1);
    group.settle(&[2, 3]);
    assert!(group.leads(1) && group.leads(2), "{}", group.show());
    group.beat(2, &[2, 3]);
    group.wire.retain(|(from, to, _)| *from != 4 && *to != 4);

    group.step(2, Input::Change(ids(&[2, 3, 4])));
    let target = group.core(2).last_index();
    let ends_the_round = |from: u64, message: &Message| {
        from == 4
            && matches!(
                message,
                Message::AppendEntriesResponse { success: true, match_index, .. }
                    if *match_index >= target
            )
    };
    group.settle_where(|from, to, message| from != 1 && to != 1 && !ends_the_round(from, message));
    assert_eq!(group.core(4).last_index(), target, "{}", group.show());
    let late = group.hold(4, 2);

    group.lose(4);
    group.drop_all_of(1);
    group.clock += TICK * HEARTBEAT;
    group.tick(1, HEARTBEAT);
    group.settle_where(|from, to, _| (from, to) == (1, 4));
    assert!(group.core(4).settled(), "{}", group.show());
    group.drop_all_of(1);
    group.tick(2, HEARTBEAT);
    group.settle_where(|from, to, _| (from, to) == (2, 4));
    an_empty_server_may_join(&mut group, 2, &[2, 3, 4], target, late);
}

/// Server 4 takes the no-op that the change's round runs to, and loses its store while its answer
/// is on the way. Leader 1 has heard of no loss, so the answer ends the round and the joint entry
/// goes in. That is no fault of the leader. The answer arrives after the loss, and it is the lost
/// store's all the same: check 13 goes by the number of the store that gave it.
// D-237
#[test]
fn a_late_answer_of_a_lost_store_is_not_taken_for_the_next_ones() {
    let mut group = Group::begin(&[1, 2, 3], &[4], Variants::default());
    group.step(1, Input::Change(ids(&[1, 2, 4])));
    let target = group.core(1).last_index();
    let ends_the_round = |from: u64, message: &Message| {
        from == 4
            && matches!(
                message,
                Message::AppendEntriesResponse { success: true, match_index, .. }
                    if *match_index >= target
            )
    };
    group.settle_where(|from, _, message| !ends_the_round(from, message));
    assert_eq!(group.core(4).last_index(), target, "{}", group.show());
    let late = group.hold(4, 1);
    assert!(!late.is_empty(), "{}", group.show());

    group.lose(4);
    let joint = |group: &Group| group.core(1).membership().new_voters.is_some();
    assert!(!joint(&group), "{}", group.show());
    group.wire.extend(late);
    group.settle_where(|from, to, _| (from, to) == (4, 1));
    assert!(joint(&group), "{}", group.show());
    assert_eq!(group.core(4).last_index(), 0, "server 4 holds nothing");
    group.verdict().unwrap();

    group.pass(&[1, 2, 3, 4], 10 * WINDOW);
    assert!(group.has_changed_to(1, &[1, 2, 4]), "{}", group.show());
    group.verdict().unwrap();
}

/// Server 3 loses its store twice, and the word for the first rebuilt store comes to the second. Two of the draws of
/// `seed` say who leads and how many writes there were, and two how long the word is late and whether the second
/// store has answered before it comes. Gives whether that store took it. After its own word it votes if stores vote `again`
/// (D-315), and the one server that is left beside it is elected.
fn a_word_comes_to_the_next_store(
    seed: u64,
    again: bool,
    variants: Variants,
) -> Result<(), String> {
    let mut draws = seed.wrapping_add(1).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    let mut draw = |below: u64| {
        draws = (draws ^ (draws >> 29)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        (draws >> 33) % below
    };
    let all = [1, 2, 3];
    let mut group = Group::new(&all, &[], variants);
    (group.names, group.again) = (true, again);
    all.iter().for_each(|&id| group.restart(id));
    let leader = 1 + draw(2);
    group.elect(leader, &all);
    for write in 0..=draw(4) {
        group.propose(leader, &format!("w{write}"));
        group.settle(&all);
    }
    group.lose(3);
    let word = |message: &Message| matches!(message, Message::SettledAppend { .. });
    let mut held = Vec::new();
    while held.is_empty() {
        group.clock += TICK * HEARTBEAT;
        group.tick(leader, HEARTBEAT);
        group.settle_where(|_, _, message| !word(message));
        held = group.hold(leader, 3);
        assert!(group.events.len() < 10_000, "seed {seed}: no word goes out");
    }
    assert_eq!(group.words(), 0, "seed {seed}: the word is held");
    group.lose(3);
    for _ in 0..draw(3) {
        group.beat(leader, &[1, 2]);
    }
    if draw(2) == 1 {
        // The leader hears the second store's number, and says the word for that one from then on.
        group.tick(leader, HEARTBEAT);
        group.settle_where(|from, to, _| (from, to) == (leader, 3));
        group.settle_where(|from, to, _| (from, to) == (3, leader));
    }
    for (from, to, message) in held {
        group.deliver(from, to, message);
    }
    if group.words() > 0 || group.core(3).settled() {
        return Err(format!(
            "the store took the word that was for the store before it, and nobody has settled its own loss \
             (fences {})",
            group.fences()
        ));
    }
    for _ in 0..4 {
        group.beat(leader, &all);
    }
    // D-315: a store that votes again has its own fence, and one stands for both where neither store votes.
    let fences = if again { 2 } else { 1 };
    if !group.core(3).settled() || (group.fences(), group.words()) != (fences, 1) {
        let (fences, words) = (group.fences(), group.words());
        return Err(format!(
            "the second store is not told of its own loss: fences {fences}, words {words}"
        ));
    }
    // The leader is away, so the third server is elected with the vote of the second store or not at all.
    if group.wins(3 - leader, &[3 - leader, 3]) != again {
        return Err(format!(
            "the second store votes and must not, or does not and must: {}",
            group.show()
        ));
    }
    group.verdict()
}

/// The word that a loss is settled is for one store (D-312): on no seed does the next store of the same server take
/// it, and that one is told by a word of its own. The leader is the same, so its one fence stands behind both losses:
/// the store in between has voted for nobody. Where such a store votes again (D-315) each has its own fence, and the
/// second one's vote elects a leader. The store of `WordForAnotherStoreTaken` takes the late word on every seed.
#[test]
fn a_late_word_for_a_store_that_is_gone_is_not_taken_by_the_next_one() {
    let takes = Variants::of(&[Variant::WordForAnotherStoreTaken]);
    for (seed, again) in (0..1_000).flat_map(|seed| [(seed, false), (seed, true)]) {
        let right = a_word_comes_to_the_next_store(seed, again, Variants::default());
        assert_eq!(right, Ok(()), "seed {seed}, votes again: {again}");
        let broken = a_word_comes_to_the_next_store(seed, again, takes);
        let why = broken.expect_err("the variant takes no late word");
        assert!(
            why.starts_with("the store took the word that was for the store before it"),
            "seed {seed}, votes again: {again}: {why}"
        );
    }
}
