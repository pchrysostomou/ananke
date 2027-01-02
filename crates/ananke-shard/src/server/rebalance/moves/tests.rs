//! What the task remembers of a move, round by round. Range 2 is on nodes 1, 2 and 3, node 2 leads
//! it, and its replica on node 1 goes to node 4.

use std::time::Duration;

use ananke_env::RangeState;
use bytes::Bytes;

use super::*;
use crate::rebalance::{Action, RangeView, Settings, step};
use crate::registry::NodeRecord;

const RANGE: RangeId = RangeId(2);
const FROM: ServerId = ServerId(1);
const TO: ServerId = ServerId(4);
/// The patience, in milliseconds.
const LIMIT: u64 = 2_000;
const MOVING: Option<Pending> = Some(Pending::Move { from: FROM, to: TO });

/// The range at `generation`, with `voters`.
fn described(generation: u64, voters: [u64; 3]) -> RangeDescriptor {
    RangeDescriptor {
        range: RANGE,
        start: Bytes::from_static(b"a"),
        end: Bytes::from_static(b"b"),
        generation,
        voters: voters.map(ServerId).to_vec(),
        state: RangeState::Live,
        since: 0,
    }
}

/// What one round hears. [`Self::new`] has the range as it was before the move, and its leader's
/// word that no change is in flight.
struct Round {
    now: u64,
    /// Meta's record, if meta has the range.
    meta: Option<RangeDescriptor>,
    /// The node that says it leads, and its term.
    leader: Option<(u64, u64)>,
    changing: bool,
    /// Whether the replicas say that the range is live. One that merges or is frozen is not.
    live: bool,
    /// The two ends of the change, if the leader names them.
    swaps: Option<(ServerId, ServerId)>,
    /// A node that was replaced as the leader and does not know it yet, and its term. It says that
    /// no change is in flight.
    replaced: Option<(u64, u64)>,
    /// What the leader answers when it is asked for its descriptor, if it answers.
    held: Option<RangeDescriptor>,
    /// The generation that the leader says it is at, if that is not the one of `held`, or 5.
    at: Option<u64>,
    /// Whether node 4 still holds something of the range, and whether it answers at all.
    leftover: bool,
    silent: bool,
    /// Whether node 4 is to go, and whether a re-seed built its engine.
    draining: bool,
    reseeded: bool,
    never_retried: bool,
}

impl Round {
    fn new(now: u64) -> Self {
        Self {
            now,
            meta: Some(described(5, [1, 2, 3])),
            leader: Some((2, 7)),
            changing: false,
            live: true,
            swaps: None,
            replaced: None,
            held: Some(described(5, [1, 2, 3])),
            at: None,
            leftover: false,
            silent: false,
            draining: false,
            reseeded: false,
            never_retried: false,
        }
    }

    /// What is under way for the range after this round, if it is in the view, and what the task has
    /// to do.
    fn heard(self, moves: &mut Moves) -> (Option<Pending>, Vec<Next>) {
        let (range, _, next) = self.seen(moves);
        (range.and_then(|seen| seen.pending), next)
    }

    /// How the view has the range after this round, if it does, whether the leader was asked for its
    /// descriptor, and what the task has to do.
    fn seen(self, moves: &mut Moves) -> (Option<RangeView>, bool, Vec<Next>) {
        let (mut view, asked, next) = self.view(moves);
        (view.ranges.remove(&RANGE), asked, next)
    }

    /// The same with the whole view.
    fn view(self, moves: &mut Moves) -> (View, bool, Vec<Next>) {
        let held_at = self.held.as_ref().map_or(5, |held| held.generation);
        let mut answers = BTreeMap::new();
        for node in 1..=5 {
            let leads = self.leader.is_some_and(|(leader, _)| leader == node);
            let holds = node < 4 || leads || (node == 4 && self.leftover);
            let replaced = self.replaced.filter(|(leader, _)| *leader == node);
            let replica = ReplicaSummary {
                range: RANGE,
                term: replaced.or(self.leader).map_or(6, |(_, term)| term),
                generation: self.at.unwrap_or(held_at),
                leads: leads || replaced.is_some(),
                quarantined: false,
                changing: leads && self.changing,
                swaps: self.swaps.filter(|_| leads && self.changing),
                handing_over: false,
                live: self.live,
            };
            let said = NodeSummary {
                reseeded: self.reseeded && node == 4,
                replicas: holds.then_some(replica).into_iter().collect(),
            };
            if !(self.silent && node == 4) {
                answers.insert(ServerId(node), said);
            }
        }
        let address = "10.0.0.1:1".parse().expect("an address");
        let record = |node| NodeRecord {
            address,
            draining: self.draining && node == 4,
            changes: 1,
            store: None,
        };
        let nodes = (1..=5).map(|node| (ServerId(node), record(node)));
        let nodes = nodes.collect();
        let mut records: Vec<_> = self.meta.into_iter().collect();
        moves.recall(&mut records);
        let quiet = moves.quiet(&answers, &records);
        assert!(
            quiet
                .iter()
                .all(|asked| Some(asked.2.0) == self.leader.map(|led| led.0))
        );
        let asked = !quiet.is_empty();
        let held = self.held.filter(|_| asked).map(|held| (RANGE, held));
        let held = held.into_iter().collect();
        moves.correct(&mut records, &held);
        let known = (&held, &behind(&answers, &records));
        let mut view = View::of(&nodes, &records, &answers, false);
        let now = Instant::ZERO + Duration::from_millis(self.now);
        let next = moves.settle(&mut view, &answers, known, now, self.never_retried);
        let given_up = moves.asked.get(&RANGE).map(|moved| moved.stands) == Some(Stands::GivenUp);
        // One that the task did not ask for has a test of its own.
        if !moves.found.contains_key(&RANGE) {
            assert_eq!(
                view.given_up.contains(&RANGE),
                given_up && view.ranges.contains_key(&RANGE),
                "the policy hears which places are kept for a move that was given up"
            );
        }
        let stands = moves.asked.get(&RANGE).map(|moved| moved.stands);
        let left_alone = matches!(stands, Some(Stands::LeftAlone(_)));
        let under_way = view.ranges.get(&RANGE).map(|seen| changes(seen.pending));
        assert_eq!(
            view.left_alone.contains(&RANGE),
            left_alone && under_way == Some(false),
            "and which ranges are left alone after one"
        );
        (view, asked, next)
    }
}

/// The task asked at 0 ms.
fn begun() -> Moves {
    let mut moves = Moves::default();
    moves.ask(&described(5, [1, 2, 3]), FROM, TO, Instant::ZERO);
    moves
}

fn again(leader: u64, generation: u64) -> Vec<Next> {
    vec![Next::Again {
        range: RANGE,
        leader: ServerId(leader),
        generation,
        from: FROM,
        to: TO,
    }]
}

fn ended(phase: RebalancePhase) -> Vec<Next> {
    vec![Next::Ended {
        range: RANGE,
        from: FROM,
        to: TO,
        phase,
    }]
}

/// The range is left alone for [`PASSED_OVER`] rounds from `now` on, and then nothing is known of
/// it.
fn left_alone(moves: &mut Moves, now: u64) {
    for round in 0..u64::from(PASSED_OVER) {
        let (pending, next) = Round::new(now + round).heard(moves);
        assert_eq!(
            (pending, next),
            (Some(Pending::HandOver), vec![]),
            "round {round}"
        );
    }
    assert_eq!(Round::new(now + 100).heard(moves), (None, vec![]));
    assert!(moves.asked.is_empty());
}

/// The leader's word that no change is in flight ends nothing: its descriptor has to say that the
/// move is done.
#[test]
fn a_move_is_done_once_the_leaders_descriptor_says_so() {
    let mut moves = begun();
    let changing = Round {
        changing: true,
        ..Round::new(100)
    };
    assert_eq!(changing.heard(&mut moves), (MOVING, vec![]));
    let unheard = Round {
        held: None,
        ..Round::new(200)
    };
    assert_eq!(unheard.heard(&mut moves), (MOVING, vec![]));
    let held = Some(described(6, [2, 3, 4]));
    let done = Round {
        held,
        ..Round::new(LIMIT + 300)
    };
    assert_eq!(done.heard(&mut moves), (None, ended(RebalancePhase::Done)));
    assert!(moves.asked.is_empty());
}

#[test]
fn a_request_that_was_lost_is_sent_again_until_the_patience_ends() {
    let mut moves = begun();
    for now in [100, 200, LIMIT - 1] {
        assert_eq!(Round::new(now).heard(&mut moves), (MOVING, again(2, 5)));
    }
    let (pending, next) = Round::new(LIMIT).heard(&mut moves);
    assert_eq!(next, ended(RebalancePhase::Abandoned));
    assert_eq!(pending, Some(Pending::HandOver), "it takes up no slot");
    // That round was the first of those in which the range is left alone.
    for now in 1..u64::from(PASSED_OVER) {
        let heard = Round::new(LIMIT + now).heard(&mut moves);
        assert_eq!(heard, (Some(Pending::HandOver), vec![]));
    }
    assert_eq!(Round::new(LIMIT + 10).heard(&mut moves), (None, vec![]));
}

/// The change went with its leader. The next one is asked, unless node 4 has something of the range
/// left, does not answer, is to go itself, or has an engine that a re-seed built.
#[test]
fn a_change_that_was_lost_is_asked_of_the_next_leader() {
    let mut moves = begun();
    let changing = Round {
        changing: true,
        ..Round::new(100)
    };
    assert_eq!(changing.heard(&mut moves), (MOVING, vec![]));
    let nobody = Round {
        leader: None,
        ..Round::new(200)
    };
    assert_eq!(nobody.heard(&mut moves), (MOVING, vec![]));
    let leader = Some((3, 8));
    let left = Round {
        leader,
        leftover: true,
        ..Round::new(300)
    };
    assert_eq!(left.heard(&mut moves), (MOVING, vec![]));
    let silent = Round {
        leader,
        silent: true,
        ..Round::new(400)
    };
    assert_eq!(silent.heard(&mut moves), (MOVING, vec![]));
    let to_go = Round {
        leader,
        draining: true,
        ..Round::new(420)
    };
    assert_eq!(to_go.heard(&mut moves), (MOVING, vec![]), "node 4 is to go");
    let rebuilt = Round {
        leader,
        reseeded: true,
        ..Round::new(440)
    };
    assert_eq!(rebuilt.heard(&mut moves), (MOVING, vec![]), "re-seeded");
    let next = Round {
        leader,
        ..Round::new(500)
    };
    assert_eq!(next.heard(&mut moves), (MOVING, again(3, 5)));
    // A split since then has raised the generation, and the voters are the same.
    let held = Some(described(6, [1, 2, 3]));
    let split = Round {
        leader,
        held,
        ..Round::new(600)
    };
    assert_eq!(split.heard(&mut moves), (MOVING, again(3, 6)));
    // Somebody else has moved the range: this move is none of its any more.
    let held = Some(described(7, [2, 3, 5]));
    let other = Round {
        leader,
        held,
        ..Round::new(700)
    };
    assert_eq!(other.heard(&mut moves).1, vec![]);
}

/// Two nodes say that they lead. The one of the later term is heard: the other one, which was
/// replaced, is not asked again, and its word frees no place.
#[test]
fn of_two_leaders_the_one_of_the_later_term_is_heard() {
    let mut moves = begun();
    let two = |now, changing| Round {
        leader: Some((3, 8)),
        replaced: Some((2, 7)),
        changing,
        ..Round::new(now)
    };
    assert_eq!(two(100, true).heard(&mut moves), (MOVING, vec![]));
    assert_eq!(two(200, false).heard(&mut moves), (MOVING, again(3, 5)));
    let given_up = (MOVING, ended(RebalancePhase::Abandoned));
    assert_eq!(two(LIMIT, true).heard(&mut moves), given_up);
    assert_eq!(two(LIMIT + 100, true).heard(&mut moves), (MOVING, vec![]));
}

/// The change went with its leader, and node 1 leads next, whose replica is to go. It is not asked:
/// the move ends in that round and takes up no slot. With the change in its log it goes on with it.
#[test]
fn a_leader_is_not_asked_to_take_itself_out() {
    let mut moves = begun();
    let leads = |now, changing| Round {
        leader: Some((1, 8)),
        changing,
        ..Round::new(now)
    };
    assert_eq!(leads(100, true).heard(&mut moves), (MOVING, vec![]));
    let (pending, next) = leads(200, false).heard(&mut moves);
    assert_eq!(next, ended(RebalancePhase::Abandoned));
    assert_eq!(pending, Some(Pending::HandOver), "it takes up no slot");
    // That round was the first of those in which the range is left alone.
    for now in 1..u64::from(PASSED_OVER) {
        let heard = leads(200 + now, false).heard(&mut moves);
        assert_eq!(heard, (Some(Pending::HandOver), vec![]));
    }
    assert_eq!(leads(300, false).heard(&mut moves), (None, vec![]));
}

/// Why the range is left alone after that. Node 1 is to go and leads ranges 2 and 3. Node 2 wins
/// range 2 each time that it is handed over, and loses it to node 1 again before anything of a
/// change is in a log. The policy takes the lowest range first, so without the pause range 2 would
/// take the only slot in every round, and range 3 would never leave node 1.
#[test]
fn a_range_whose_leadership_comes_back_each_time_holds_up_no_other() {
    let mut moves = Moves::default();
    let settings = Settings {
        moves: 1,
        ..Settings::default()
    };
    let address = "10.0.0.1:1".parse().expect("an address");
    let record = |node| NodeRecord {
        address,
        draining: node == 1,
        changes: 1,
        store: None,
    };
    let nodes = (1..=5).map(|node| (ServerId(node), record(node)));
    let nodes = nodes.collect();
    let mut three = described(5, [1, 3, 5]);
    three.range = RangeId(3);
    let mut ranges = [described(5, [1, 2, 3]), three];
    let mut leaders = [ServerId(1); 2];
    let mut asked = 0;
    for round in 0..60 {
        let now = Instant::ZERO + Duration::from_millis(100 * round);
        let says = |node: ServerId| {
            let held = ranges.iter().zip(&leaders);
            let held = held.filter(|(range, _)| range.voters.contains(&node));
            let replicas = held.map(|(range, leader)| ReplicaSummary {
                range: range.range,
                term: 7,
                generation: range.generation,
                leads: *leader == node,
                quarantined: false,
                changing: false,
                swaps: None,
                handing_over: false,
                live: true,
            });
            NodeSummary {
                reseeded: false,
                replicas: replicas.collect(),
            }
        };
        let answers = (1..=5).map(|node| (ServerId(node), says(ServerId(node))));
        let answers = answers.collect();
        let held = ranges.iter().map(|range| (range.range, range.clone()));
        let held = held.collect();
        let known = (&held, &behind(&answers, &ranges));
        let mut view = View::of(&nodes, &ranges, &answers, false);
        moves.settle(&mut view, &answers, known, now, false);
        for action in step(&view, &settings) {
            let (Action::Move { range, .. } | Action::Transfer { range, .. }) = action;
            let at = usize::from(range == RangeId(3));
            match action {
                Action::Transfer { to, .. } => leaders[at] = to,
                Action::Move { from, to, .. } => {
                    moves.ask(&ranges[at], from, to, now);
                    if leaders[at] == ServerId(2) {
                        leaders[at] = ServerId(1);
                        asked += 1;
                    } else {
                        let voters = ranges[at].voters.iter_mut();
                        voters.for_each(|voter| *voter = if *voter == from { to } else { *voter });
                        ranges[at].generation += 1;
                    }
                }
            }
        }
    }
    assert!(asked > 2, "range 2 goes round: {asked}");
    assert!(ranges[0].voters.contains(&ServerId(1)));
    assert!(
        !ranges[1].voters.contains(&ServerId(1)),
        "range 3 is held up"
    );
}

/// Where nobody answers for the range, the move is abandoned too. The range takes up its slot until
/// a leader has said that no change is in flight, however long that takes.
#[test]
fn an_abandoned_move_takes_up_its_slot_until_its_leader_has_spoken() {
    let mut moves = begun();
    let nobody = |now| Round {
        leader: None,
        ..Round::new(now)
    };
    let changing = |now| Round {
        changing: true,
        ..Round::new(now)
    };
    assert_eq!(nobody(LIMIT - 1).heard(&mut moves), (MOVING, vec![]));
    assert_eq!(moves.open().count(), 1);
    let given_up = (MOVING, ended(RebalancePhase::Abandoned));
    assert_eq!(nobody(LIMIT).heard(&mut moves), given_up);
    assert_eq!(moves.open().count(), 0, "it has been named");
    for now in [3_000, 9_000] {
        assert_eq!(nobody(now).heard(&mut moves), (MOVING, vec![]));
        assert_eq!(changing(now + 100).heard(&mut moves), (MOVING, vec![]));
    }
    // It completed all the same, and the next change of the range is somebody else's.
    let meta = Some(described(6, [2, 3, 4]));
    let late = Round {
        meta,
        ..changing(9_500)
    };
    assert_eq!(late.heard(&mut moves), (Some(Pending::Change), vec![]));
    left_alone(&mut moves, 10_000);

    let mut moves = begun();
    assert_eq!(changing(LIMIT).heard(&mut moves), given_up);
    let (pending, _) = Round::new(LIMIT + 100).heard(&mut moves);
    assert_eq!(pending, Some(Pending::HandOver));
    // Left alone, a range whose leader does not answer has used up no round, and one that changes
    // all the same takes up a slot.
    assert_eq!(
        nobody(LIMIT + 200).heard(&mut moves).0,
        Some(Pending::HandOver)
    );
    let busy = changing(LIMIT + 300).heard(&mut moves);
    assert_eq!(busy, (Some(Pending::Change), vec![]));
    let left = moves.asked.get(&RANGE).map(|moved| moved.stands);
    assert_eq!(left, Some(Stands::LeftAlone(PASSED_OVER - 1)));
}

/// Meta's record is behind the move for some rounds. The view has the new voters all the same, and
/// knows a leader that meta does not name.
#[test]
fn a_done_move_whose_record_is_late_is_seen_as_done() {
    let mut moves = begun();
    let after = described(6, [2, 3, 4]);
    let leader = Some((4, 8));
    let held = Some(after.clone());
    let done = Round {
        leader,
        held,
        ..Round::new(300)
    };
    assert_eq!(done.heard(&mut moves), (None, ended(RebalancePhase::Done)));
    assert_eq!(moves.later.get(&RANGE), Some(&after));
    let mut records = vec![described(5, [1, 2, 3])];
    moves.recall(&mut records);
    assert_eq!(records, std::slice::from_ref(&after));
    assert_eq!(moves.later.get(&RANGE), Some(&after), "for the next round");
    let mut records = vec![after.clone()];
    moves.recall(&mut records);
    assert_eq!(records, [after]);
    assert!(moves.later.is_empty(), "meta has caught up");
}

/// A range that was merged into another one has no leader any more. Its move is abandoned like
/// others, and then forgotten.
#[test]
fn a_move_of_a_range_that_is_gone_is_abandoned_and_forgotten() {
    let mut moves = begun();
    let gone = |now| Round {
        meta: None,
        leader: None,
        ..Round::new(now)
    };
    assert_eq!(gone(100).heard(&mut moves), (None, vec![]));
    let given_up = ended(RebalancePhase::Abandoned);
    assert_eq!(gone(LIMIT).heard(&mut moves), (None, given_up));
    assert!(moves.asked.is_empty());
}

/// SHARD.md §10's `MoveNeverRetried`: nothing is sent again and nothing is said, and the move takes
/// up its slot.
#[test]
fn the_variant_waits_for_a_change_that_has_gone() {
    let mut moves = begun();
    for now in [100, LIMIT, 60_000] {
        let round = Round {
            never_retried: true,
            ..Round::new(now)
        };
        assert_eq!(round.heard(&mut moves), (MOVING, vec![]));
    }
}

/// An office before this one began a change, and the range's leader names both its ends. It counts at
/// both of them, also while the leader names none, as between the change's last configuration and
/// the commit of it, and while the range has no leader. The task asks for nothing, and says nothing
/// of how the change ends.
#[test]
fn a_change_that_the_task_did_not_ask_for_counts_until_a_leader_says_that_it_is_over() {
    let mut moves = Moves::default();
    let named = Round {
        changing: true,
        swaps: Some((FROM, TO)),
        ..Round::new(100)
    };
    assert_eq!(named.heard(&mut moves), (MOVING, vec![]));
    let unnamed = Round {
        changing: true,
        ..Round::new(200)
    };
    assert_eq!(unnamed.heard(&mut moves), (MOVING, vec![]));
    let no_leader = Round {
        leader: None,
        ..Round::new(300)
    };
    assert_eq!(no_leader.heard(&mut moves), (MOVING, vec![]));
    // The leader says that none is in flight. Until it has said which voters there are now, meta may
    // still have the old ones.
    let no_descriptor = Round {
        held: None,
        ..Round::new(400)
    };
    assert_eq!(no_descriptor.heard(&mut moves), (MOVING, vec![]));
    let over = Round {
        held: Some(described(6, [2, 3, 4])),
        ..Round::new(500)
    };
    assert_eq!(over.heard(&mut moves), (None, vec![]));
    assert!(moves.found.is_empty(), "it is over");
    // Meta is behind, so the task goes on with what the leader gave.
    let later = moves.later.get(&RANGE).map(voters);
    assert_eq!(later, Some(BTreeSet::from([2, 3, 4].map(ServerId))));
}

/// A change that the task did not ask for is given up once the patience has ended since the task first
/// heard of it, whether the range has no leader or one that calls it under way. It goes on counting at
/// both its ends, and nothing is said of it. It is given up no longer once a leader says that none is in
/// flight. A change with other ends is another one, for which the time begins anew.
// D-277
#[test]
fn a_change_that_the_task_did_not_ask_for_is_given_up_after_the_patience() {
    let first = (FROM, TO);
    let second = (ServerId(2), ServerId(5));
    let mut moves = Moves::default();
    let named = |ends| (Some(3), true, Some(ends));
    let (gone, quiet) = ((None, false, None), (Some(3), false, None));
    for (now, (leader, changing, swaps), counts, given_up, why) in [
        (100, named(first), first, false, "it is new"),
        (99 + LIMIT, gone, first, false, "the patience has not ended"),
        (100 + LIMIT, gone, first, true, "nobody leads the range"),
        (
            200 + LIMIT,
            named(first),
            first,
            true,
            "its leader calls it under way",
        ),
        (
            300 + LIMIT,
            named(second),
            second,
            false,
            "it is another one",
        ),
        (
            299 + 2 * LIMIT,
            named(second),
            second,
            false,
            "that one has its own patience",
        ),
        (
            300 + 2 * LIMIT,
            named(second),
            second,
            true,
            "which has ended",
        ),
        (
            400 + 2 * LIMIT,
            quiet,
            second,
            false,
            "it is over, and the voters are not known yet",
        ),
        (
            500 + 2 * LIMIT,
            gone,
            second,
            true,
            "and nobody is there to give them",
        ),
    ] {
        let round = Round {
            leader: leader.map(|leader| (leader, 7)),
            changing,
            swaps,
            held: None,
            ..Round::new(now)
        };
        let (view, _, next) = round.view(&mut moves);
        let (from, to) = counts;
        let pending = Some(Pending::Move { from, to });
        assert_eq!(view.ranges[&RANGE].pending, pending, "at {now} ms: {why}");
        assert_eq!(
            view.given_up.contains(&RANGE),
            given_up,
            "at {now} ms: {why}"
        );
        assert_eq!(next, [], "at {now} ms: {why}");
    }
    let (view, _, next) = Round::new(600 + 2 * LIMIT).view(&mut moves);
    assert_eq!((view.ranges[&RANGE].pending, next), (None, vec![]));
    assert!(
        view.given_up.is_empty() && moves.found.is_empty(),
        "it is over"
    );
}

/// A change whose ends no leader has named takes up a slot, and no more is known of it. One that
/// nobody has spoken of is not known at all: the office waits for that ([`Memory::sees`]).
#[test]
fn a_change_without_ends_takes_up_a_slot() {
    let mut moves = Moves::default();
    let no_leader = Round {
        leader: None,
        ..Round::new(100)
    };
    assert_eq!(no_leader.heard(&mut moves), (None, vec![]));
    let unnamed = Round {
        changing: true,
        ..Round::new(200)
    };
    assert_eq!(unnamed.heard(&mut moves), (Some(Pending::Change), vec![]));
}

/// A range is frozen for a merge while a move of it is open whose request was lost. The task does not
/// look at that: it asks again in each round, and the leader takes no change of a frozen range. Once
/// the patience has ended the move is given up, and since no change is in flight it takes up no slot
/// from then on. The range is left alone for five rounds, of which that one is the first.
#[test]
fn a_move_of_a_range_that_is_frozen_is_given_up_and_its_slot_is_free() {
    let mut moves = begun();
    let frozen = |now| {
        let mut held = described(6, [1, 2, 3]);
        held.state = RangeState::Subsumed {
            into: 9,
            into_start: Bytes::new(),
            begun: 3,
            index: 4,
        };
        Round {
            live: false,
            held: Some(held),
            ..Round::new(now)
        }
    };
    for now in [500, 1_000, 1_500] {
        assert_eq!(frozen(now).heard(&mut moves), (MOVING, again(2, 6)));
    }
    let given_up = ended(RebalancePhase::Abandoned);
    let free = Some(Pending::HandOver);
    assert_eq!(frozen(LIMIT).heard(&mut moves), (free, given_up));
    assert!(!changes(free), "it takes up no slot");
    for round in 1..u64::from(PASSED_OVER) {
        let now = LIMIT + 500 * round;
        assert_eq!(frozen(now).heard(&mut moves), (free, vec![]), "{round}");
    }
    assert_eq!(frozen(9_000).heard(&mut moves), (None, vec![]));
    assert!(moves.asked.is_empty(), "it is forgotten");
}

/// The three voters that a range has in the view.
fn voters_in(range: Option<&RangeView>) -> Vec<u64> {
    let range = range.expect("the view has the range");
    range.voters.iter().map(|voter| voter.0).collect()
}

/// The task gave a move up, and its change was done all the same. In the round in which the leader
/// says that none is in flight, the view has the new voters. It counts the replica where it is.
#[test]
fn a_given_up_move_that_was_done_after_all_is_seen_in_the_round_that_ends_it() {
    let mut moves = begun();
    let changing = Round {
        changing: true,
        ..Round::new(LIMIT)
    };
    let given_up = (MOVING, ended(RebalancePhase::Abandoned));
    assert_eq!(changing.heard(&mut moves), given_up);
    let done = Round {
        held: Some(described(6, [2, 3, 4])),
        ..Round::new(LIMIT + 200)
    };
    let (range, asked, next) = done.seen(&mut moves);
    assert!(asked, "the leader is at a later generation");
    assert_eq!(voters_in(range.as_ref()), [2, 3, 4]);
    // The range is left alone as after every move that was given up, and nothing more is said of it.
    let left_alone = range.and_then(|seen| seen.pending);
    assert_eq!((left_alone, next), (Some(Pending::HandOver), vec![]));
}

/// The leader of a move that was given up is further, and has not given its descriptor. The task does
/// not know where the replica is, so both ends go on counting until it does.
#[test]
fn a_given_up_move_counts_at_both_ends_until_its_leader_has_given_the_voters() {
    let mut moves = begun();
    let changing = Round {
        changing: true,
        ..Round::new(LIMIT)
    };
    assert_eq!(changing.heard(&mut moves).0, MOVING);
    for now in [LIMIT + 200, LIMIT + 400] {
        let unheard = Round {
            held: None,
            at: Some(6),
            ..Round::new(now)
        };
        let (range, asked, next) = unheard.seen(&mut moves);
        assert!(asked);
        assert_eq!(voters_in(range.as_ref()), [1, 2, 3]);
        assert_eq!(
            (range.and_then(|seen| seen.pending), next),
            (MOVING, vec![])
        );
    }
    let given = Round {
        held: Some(described(6, [2, 3, 4])),
        ..Round::new(LIMIT + 600)
    };
    let (range, _, _) = given.seen(&mut moves);
    assert_eq!(voters_in(range.as_ref()), [2, 3, 4]);
    assert_eq!(
        moves.asked[&RANGE].stands,
        Stands::LeftAlone(PASSED_OVER - 1)
    );
}

/// A change ended before the office began, or before its leader's first word in it, and meta does not
/// have it yet. The office asks the leader once, and has the new voters in that round and from then
/// on. Where meta is as far as the leader, it asks nothing.
#[test]
fn a_new_office_asks_a_leader_that_is_further_than_meta() {
    let mut moves = Moves::default();
    let (range, asked, _) = Round::new(100).seen(&mut moves);
    assert_eq!((voters_in(range.as_ref()), asked), (vec![1, 2, 3], false));
    let ended = |now| Round {
        held: Some(described(6, [2, 3, 4])),
        ..Round::new(now)
    };
    for (now, first) in [(300, true), (500, false), (700, false)] {
        let (range, asked, next) = ended(now).seen(&mut moves);
        assert_eq!((voters_in(range.as_ref()), asked), (vec![2, 3, 4], first));
        assert_eq!(range.and_then(|seen| seen.pending), None);
        assert_eq!(next, vec![]);
    }
    // While a change is in flight the leader is not asked. The range is left alone as it is.
    let mut moves = Moves::default();
    let again = Round {
        changing: true,
        ..ended(900)
    };
    let (range, asked, _) = again.seen(&mut moves);
    assert_eq!(range.and_then(|seen| seen.pending), Some(Pending::Change));
    assert!(!asked);
}

/// Two ranges are on nodes 1, 2 and 3, and nodes 4 and 5 hold nothing. The policy begins with the
/// first range. Where its leader is further than meta and does not give its descriptor in this
/// round, that range is passed over, and the other one is planned.
#[test]
fn a_range_whose_leader_is_further_and_silent_is_passed_over_alone() {
    let other = RangeId(3);
    let begins = |further: bool| {
        let replica = |range, leads| ReplicaSummary {
            range,
            term: 7,
            generation: if further && range == RANGE { 6 } else { 5 },
            leads,
            quarantined: false,
            changing: false,
            swaps: None,
            handing_over: false,
            live: true,
        };
        let answers: BTreeMap<_, _> = (1..=5)
            .map(|node| {
                let held = [replica(RANGE, node == 2), replica(other, node == 3)];
                let replicas = held.into_iter().filter(|_| node < 4).collect();
                let said = NodeSummary {
                    reseeded: false,
                    replicas,
                };
                (ServerId(node), said)
            })
            .collect();
        let record = NodeRecord {
            address: "10.0.0.1:1".parse().expect("an address"),
            draining: false,
            changes: 1,
            store: None,
        };
        let nodes = (1..=5).map(|node| (ServerId(node), record)).collect();
        let first = described(5, [1, 2, 3]);
        let second = RangeDescriptor {
            range: other,
            ..first.clone()
        };
        let mut records = [first, second];
        let mut moves = Moves::default();
        moves.recall(&mut records);
        let asked = moves.quiet(&answers, &records);
        assert_eq!(asked.len(), usize::from(further));
        let nothing = BTreeMap::new();
        moves.correct(&mut records, &nothing);
        let known = (&nothing, &behind(&answers, &records));
        let mut view = View::of(&nodes, &records, &answers, false);
        let next = moves.settle(&mut view, &answers, known, Instant::ZERO, false);
        assert_eq!(next, vec![]);
        let begun = step(&view, &Settings::default()).into_iter();
        let begun = begun.filter_map(|action| match action {
            Action::Move { range, .. } => Some(range),
            Action::Transfer { .. } => None,
        });
        begun.collect::<Vec<_>>()
    };
    assert_eq!(begins(false).first(), Some(&RANGE));
    let passed_over = begins(true);
    assert_eq!(passed_over.first(), Some(&other));
    assert!(!passed_over.contains(&RANGE));
}
