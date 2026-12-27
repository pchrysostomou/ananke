//! The rules one by one, where the model does not reach: the way between the log's commands and the rules'
//! entries, an operator's request, a configuration that is not plain, the waits, and the order of the looks.

use super::*;

const ALL: Rules = Rules::ALL;

fn key(text: &'static str) -> Bytes {
    Bytes::from_static(text.as_bytes())
}

/// The voters of both ranges.
fn three() -> Vec<ServerId> {
    vec![ServerId(1), ServerId(2), ServerId(5)]
}

/// The same after a move.
fn moved() -> Vec<ServerId> {
    vec![ServerId(1), ServerId(2), ServerId(6)]
}

/// L before the attempt.
fn left() -> RangeDescriptor {
    RangeDescriptor {
        range: RangeId(7),
        start: key("a"),
        end: key("k"),
        generation: 4,
        voters: three(),
        state: RangeState::Live,
        since: 0,
    }
}

/// R before the attempt.
fn right() -> RangeDescriptor {
    RangeDescriptor {
        range: RangeId(8),
        start: key("k"),
        end: key("z"),
        generation: 6,
        voters: three(),
        state: RangeState::Live,
        since: 0,
    }
}

/// L from `h` on, which is 40.
fn merging() -> RangeDescriptor {
    let state = RangeState::Merging {
        right: 8,
        right_generation: 6,
        begun: 40,
    };
    RangeDescriptor { state, ..left() }
}

/// R from `f` on, which is 17.
fn frozen() -> RangeDescriptor {
    let state = RangeState::Subsumed {
        into: 7,
        into_start: key("a"),
        begun: 40,
        index: 17,
    };
    RangeDescriptor { state, ..right() }
}

fn begins() -> MergeBegin {
    MergeBegin {
        right: 8,
        right_generation: 6,
        boundary: key("k"),
        voters: three(),
    }
}

fn freezes() -> Subsume {
    Subsume {
        into: 7,
        into_start: key("a"),
        begun: 40,
        right_generation: 6,
        voters: three(),
    }
}

fn merges() -> Merge {
    Merge {
        right: frozen(),
        begun: 40,
        right_index: 17,
    }
}

fn aborts() -> MergeAbort {
    MergeAbort {
        right: 8,
        begun: 40,
    }
}

fn unfreezes() -> Unfreeze {
    Unfreeze {
        from: 7,
        begun: 40,
        index: 17,
    }
}

fn record() -> AbortRecord {
    AbortRecord {
        left: 7,
        left_start: key("a"),
        begun: 40,
    }
}

/// One of each.
fn entries() -> Vec<Entry> {
    vec![
        Entry::Begin(begins()),
        Entry::Subsume(freezes()),
        Entry::Merge(merges()),
        Entry::Abort(aborts()),
        Entry::Unfreeze(unfreezes()),
    ]
}

#[test]
fn an_entry_goes_through_the_log_and_comes_back_the_same() {
    for entry in entries() {
        let command = entry.command();
        let read = Command::decode(command.encode()).expect("the log's bytes decode");
        assert_eq!(read, command);
        assert_eq!(Entry::of(&read).expect("it is whole"), Some(entry));
    }
}

#[test]
fn a_request_and_a_read_are_no_entries_and_a_torn_descriptor_is_refused() {
    let none = [
        Command::RequestMerge { right: 8 },
        Command::MergeStatus { left: 7, begun: 40 },
    ];
    for command in none {
        assert_eq!(Entry::of(&command).expect("nothing to decode"), None);
    }
    let torn = Command::Merge {
        right: Bytes::from_static(b"torn"),
        begun: 40,
        right_index: 17,
    };
    assert!(Entry::of(&torn).is_err());
}

#[test]
fn a_request_is_refused_with_its_reason() {
    let ask = |left: &RangeDescriptor, right: &RangeDescriptor| {
        request((left, false), (right, false, false), Some(9), ALL)
    };
    assert_eq!(ask(&left(), &right()), Ok(begins()));
    let apart = RangeDescriptor {
        start: key("m"),
        ..right()
    };
    assert_eq!(ask(&left(), &apart), Err(Refusal::NotAdjacent));
    assert_eq!(ask(&merging(), &right()), Err(Refusal::NotLive));
    assert_eq!(ask(&left(), &frozen()), Err(Refusal::NotLive));
    let other = RangeDescriptor {
        voters: moved(),
        ..right()
    };
    let voters = Refusal::Voters {
        left: three(),
        right: moved(),
    };
    assert_eq!(ask(&left(), &other), Err(voters));
    for (ours, theirs) in [(true, false), (false, true)] {
        let answer = request((&left(), ours), (&right(), theirs, false), Some(9), ALL);
        assert_eq!(answer, Err(Refusal::Changing));
    }
    let answer = request((&left(), false), (&right(), false, true), Some(9), ALL);
    assert_eq!(answer, Err(Refusal::SplitOpen));
    let answer = request((&left(), false), (&right(), false, false), None, ALL);
    assert_eq!(answer, Err(Refusal::NoBound));
}

/// The model has no learners, and a joint configuration is caught there by the coordinator's looks first.
#[test]
fn an_entry_needs_a_plain_configuration_with_its_voters() {
    let plain = Configuration::of(&three());
    assert_eq!(begin(&left(), &plain, &begins(), 40, ALL), Some(merging()));
    assert_eq!(
        subsume(&right(), &plain, &freezes(), 17, ALL),
        Some(frozen())
    );
    let whole = RangeDescriptor {
        end: key("z"),
        generation: 7,
        // D-NNN: the merge's own generation, below which every write is from before it.
        since: 7,
        ..left()
    };
    let effect = merge(&merging(), &plain, &merges(), ALL);
    assert_eq!(effect, MergeEffect::Merges(whole));
    let joint = Configuration {
        new_voters: Some(moved()),
        ..plain.clone()
    };
    let learning = Configuration {
        learners: vec![ServerId(6)],
        ..plain.clone()
    };
    for at in [joint, learning, Configuration::of(&moved())] {
        assert_eq!(begin(&left(), &at, &begins(), 40, ALL), None);
        assert_eq!(subsume(&right(), &at, &freezes(), 17, ALL), None);
        let effect = merge(&merging(), &at, &merges(), ALL);
        assert_eq!(effect, MergeEffect::Aborts(left(), record()));
    }
}

#[test]
fn an_entry_needs_the_range_and_the_attempt_that_it_names() {
    let plain = Configuration::of(&three());
    // L was split after the request.
    let shorter = RangeDescriptor {
        end: key("g"),
        generation: 5,
        ..left()
    };
    assert_eq!(begin(&shorter, &plain, &begins(), 40, ALL), None);
    assert_eq!(begin(&merging(), &plain, &begins(), 44, ALL), None);
    let newer = RangeDescriptor {
        generation: 7,
        ..right()
    };
    assert_eq!(subsume(&newer, &plain, &freezes(), 17, ALL), None);
    assert_eq!(subsume(&frozen(), &plain, &freezes(), 19, ALL), None);
    let wrong = [
        RangeDescriptor {
            range: RangeId(9),
            ..frozen()
        },
        RangeDescriptor {
            generation: 5,
            ..frozen()
        },
        RangeDescriptor {
            start: key("m"),
            ..frozen()
        },
        right(),
    ];
    for right in wrong {
        let entry = Merge { right, ..merges() };
        let effect = merge(&merging(), &plain, &entry, ALL);
        assert_eq!(effect, MergeEffect::Aborts(left(), record()));
    }
    let other = Merge {
        begun: 41,
        ..merges()
    };
    let nothing = MergeEffect::Nothing;
    assert_eq!(merge(&merging(), &plain, &other, ALL), nothing);
    assert_eq!(merge(&left(), &plain, &merges(), ALL), nothing);
}

#[test]
fn an_abort_and_an_unfreeze_end_their_own_attempt_and_no_other() {
    assert_eq!(abort(&merging(), &aborts()), Some((left(), record())));
    assert_eq!(abort(&left(), &aborts()), None);
    for (right, begun) in [(8, 41), (9, 40)] {
        assert_eq!(abort(&merging(), &MergeAbort { right, begun }), None);
    }
    assert_eq!(unfreeze(&frozen(), &unfreezes()), Some(right()));
    assert_eq!(unfreeze(&right(), &unfreezes()), None);
    for (from, begun, index) in [(9, 40, 17), (7, 41, 17), (7, 40, 18)] {
        let entry = Unfreeze { from, begun, index };
        assert_eq!(unfreeze(&frozen(), &entry), None);
    }
}

#[test]
fn a_range_that_merges_or_is_frozen_takes_no_split_and_no_change() {
    assert!(may_change(&left(), false));
    assert!(!may_change(&left(), true));
    assert!(!may_change(&merging(), false));
    assert!(!may_change(&frozen(), false));
}

#[test]
fn a_look_that_was_not_taken_counts_against_going_on() {
    let answer = |question: Question, right: RangeDescriptor| {
        let status = question.answer((right, false), Some(3), ALL);
        status.expect("the term is the one in which it began")
    };
    let mut question = Question::new(7, 40, 3);
    let status = answer(question, frozen());
    assert!(!status.frozen && status.changing);
    assert_eq!(question.next(Some(3), ALL), Some(LookAt::Freeze));
    question.saw_freeze(&frozen());
    assert_eq!(question.next(Some(3), ALL), Some(LookAt::Change));
    question.saw_change(true);
    assert_eq!(question.next(Some(3), ALL), Some(LookAt::Descriptor));
    let status = answer(question, frozen());
    assert!(status.frozen && status.changing);
    // R is live, or frozen for another attempt.
    question.saw_freeze(&right());
    assert!(!answer(question, right()).frozen);
    let mut later = Question::new(7, 41, 3);
    later.saw_freeze(&frozen());
    assert!(!answer(later, frozen()).frozen);
}

#[test]
fn a_question_ends_with_the_term_in_which_it_began() {
    let mut question = Question::new(7, 40, 3);
    for _ in 0..3 {
        // The node leads R in a later term, or no more.
        for term in [Some(4), None] {
            assert_eq!(question.next(term, ALL), None);
            assert_eq!(question.answer((frozen(), false), term, ALL), None);
        }
        assert!(question.next(Some(3), ALL).is_some());
        match question.frozen {
            None => question.saw_freeze(&frozen()),
            Some(_) => question.saw_change(false),
        }
    }
    let said = question.answer((frozen(), false), Some(3), ALL);
    assert_eq!(said, Some(answer()));
}

/// The answer of R's leader that lets the merge go on.
fn answer() -> Status {
    Status {
        frozen: true,
        changing: false,
        open: false,
        right: frozen(),
    }
}

/// What L's leader sees at the tick `now`, with a wait of nine ticks.
fn view<'a>(left: &'a RangeDescriptor, applied: &'a [(ServerId, u64)], now: u64) -> View<'a> {
    View {
        left,
        records: &[],
        own_term_applied: true,
        changing: false,
        applied,
        now,
        bound: Some(9),
    }
}

fn coordinator(found: bool, now: u64) -> Coordinator {
    Coordinator::of(&merging(), found, now, ALL).expect("L is merging")
}

#[test]
fn an_answer_lets_the_merge_go_on_only_with_the_r_that_was_frozen() {
    let left = merging();
    let next = |status: &Status| {
        let mut leads = coordinator(false, 0);
        leads.heard(status, &left, ALL);
        leads.next(&view(&left, &[], 0), ALL)
    };
    assert_eq!(next(&answer()), vec![Act::AskApplied(three())]);
    let unclear = [
        (false, false, frozen()),
        (true, true, frozen()),
        (true, false, right()),
    ];
    for (frozen, changing, right) in unclear {
        let status = Status {
            frozen,
            changing,
            open: false,
            right,
        };
        assert_eq!(next(&status), vec![Act::Freeze(freezes())]);
    }
    let newer = RangeDescriptor {
        generation: 7,
        ..frozen()
    };
    let other = RangeDescriptor {
        voters: moved(),
        ..frozen()
    };
    for right in [newer, other] {
        let status = Status { right, ..answer() };
        assert_eq!(next(&status), vec![Act::Abort(aborts())]);
    }
    // R's leader has a split of R open. It freezes no R, and one that is frozen for this attempt goes on.
    let another = RangeDescriptor {
        state: frozen_for(&left, 39, 12),
        ..right()
    };
    for (right, acts) in [
        (frozen(), vec![Act::AskApplied(three())]),
        (right(), vec![Act::Abort(aborts())]),
        (another, vec![Act::Abort(aborts())]),
    ] {
        let status = Status {
            open: true,
            frozen: right == frozen(),
            changing: false,
            right,
        };
        assert_eq!(next(&status), acts, "{status:?}");
    }
}

#[test]
fn a_wait_runs_from_the_first_ask_or_from_where_a_leader_finds_the_attempt() {
    let left = merging();
    let next = |leads: &Coordinator, now: u64| leads.next(&view(&left, &[], now), ALL);
    let (asks, gives_up) = (vec![Act::Freeze(freezes())], vec![Act::Abort(aborts())]);
    let mut own = coordinator(false, 0);
    assert_eq!(own.begun(), 40);
    assert_eq!(next(&own, 100), asks);
    own.asked(100);
    own.asked(105);
    assert_eq!(next(&own, 108), asks);
    assert_eq!(next(&own, 109), gives_up);
    let found = coordinator(true, 50);
    assert_eq!(next(&found, 58), asks);
    assert_eq!(next(&found, 59), gives_up);
    let unbound = View {
        bound: None,
        ..view(&left, &[], 0)
    };
    assert_eq!(coordinator(false, 0).next(&unbound, ALL), gives_up);
    assert_eq!(Coordinator::of(&right(), true, 0, ALL), None);
}

/// Both halves of D-208's second point: the model shows no harm without them.
#[test]
fn a_coordinator_proposes_once_past_its_own_first_entry_and_never_both() {
    let left = merging();
    let all = three().into_iter().map(|server| (server, 17));
    let all: Vec<(ServerId, u64)> = all.collect();
    let mut leads = coordinator(true, 0);
    leads.heard(&answer(), &left, ALL);
    let short = [all[0], (ServerId(2), 16), all[2]];
    let behind = vec![Act::AskApplied(vec![ServerId(2)])];
    assert_eq!(leads.next(&view(&left, &short, 0), ALL), behind);
    let ready = view(&left, &all, 0);
    let early = View {
        own_term_applied: false,
        ..ready
    };
    let changing = View {
        changing: true,
        ..ready
    };
    assert!(leads.next(&early, ALL).is_empty());
    assert!(leads.next(&changing, ALL).is_empty());
    let acts = leads.next(&ready, ALL);
    assert_eq!(acts, vec![Act::Merge(merges())]);
    leads.proposed(&acts[0]);
    for now in [0, 100] {
        assert!(leads.next(&view(&left, &all, now), ALL).is_empty());
    }
    let mut leads = coordinator(true, 0);
    let late = view(&left, &[], 9);
    let early = View {
        own_term_applied: false,
        ..late
    };
    assert!(leads.next(&early, ALL).is_empty());
    let acts = leads.next(&late, ALL);
    assert_eq!(acts, vec![Act::Abort(aborts())]);
    leads.proposed(&acts[0]);
    assert!(leads.next(&late, ALL).is_empty());
}

#[test]
fn a_coordinator_unfreezes_r_on_the_record_of_its_own_attempt() {
    let mut leads = coordinator(false, 0);
    leads.heard(&answer(), &merging(), ALL);
    let left = left();
    let next = |records: &[AbortRecord]| {
        let seen = View {
            records,
            ..view(&left, &[], 0)
        };
        leads.next(&seen, ALL)
    };
    assert_eq!(next(&[record()]), vec![Act::Unfreeze(unfreezes())]);
    let other = AbortRecord {
        begun: 41,
        ..record()
    };
    // Another range's attempt can have the same number. L has its record if it took that range in, and R
    // too then.
    let anothers = AbortRecord {
        left: 9,
        ..record()
    };
    assert!(next(&[other, anothers]).is_empty());
    assert!(next(&[]).is_empty());
}

/// Only L's own replica can still need R, and not another one of the node that has applied as little.
/// A coordinator that has proposed the abort asks for nothing until its record is there, though it knows how R
/// is frozen, and it never goes by its own node's R. That holds for one that keeps every rule, and for
/// one that does without any other rule that a node can leave out. One without [`Rule::UnfreezeOnRecord`]
/// goes by its own R, and asks for the unfreeze with the abort and at every tick after it.
// D-NNN
#[test]
fn only_a_coordinator_without_that_rule_frees_r_before_the_record() {
    let (left, own) = (merging(), frozen());
    let late = view(&left, &[], 1_000);
    let (abort, unfreeze) = (Act::Abort(aborts()), Act::Unfreeze(unfreezes()));
    let others = [
        Rule::SameVoters,
        Rule::EveryRightApplied,
        Rule::HigherGeneration,
        Rule::Resume,
        Rule::Gate,
    ];
    for rules in others.map(Rules::without).into_iter().chain([ALL]) {
        let mut waits = coordinator(true, 0);
        waits.saw_own(&own, &left, rules);
        assert_eq!(waits.index, None);
        waits.heard(&answer(), &left, rules);
        assert_eq!(waits.index, Some(unfreezes().index));
        assert_eq!(waits.next(&late, rules), std::slice::from_ref(&abort));
        waits.proposed(&abort);
        assert_eq!(waits.next(&late, rules), []);
        assert_eq!(waits.next(&late, rules), []);
    }
    let rules = Rules::without(Rule::UnfreezeOnRecord);
    let mut early = coordinator(true, 0);
    early.saw_own(&right(), &left, rules);
    assert_eq!(early.next(&late, rules), std::slice::from_ref(&abort));
    early.saw_own(&own, &left, rules);
    assert_eq!(early.next(&late, rules), [abort.clone(), unfreeze.clone()]);
    early.proposed(&abort);
    assert_eq!(early.next(&late, rules), std::slice::from_ref(&unfreeze));
    assert_eq!(early.next(&late, rules), [unfreeze]);
}

#[test]
fn a_collector_keeps_r_for_the_l_of_its_own_node_alone() {
    let whole = RangeDescriptor {
        end: key("z"),
        generation: 7,
        ..left()
    };
    let held = |descriptor: RangeDescriptor| Held {
        descriptor,
        initialised: true,
        applied: 3,
    };
    let another = RangeDescriptor {
        range: RangeId(9),
        start: key("z"),
        end: key("zz"),
        ..left()
    };
    let gone = |held: &[Held]| second_proof(ServerId(8), &frozen(), &whole, held, ALL);
    assert!(gone(&[held(another.clone())]));
    assert!(!gone(&[held(another), held(left())]));
}

#[test]
fn a_frozen_range_asks_by_the_start_of_l_and_by_its_own() {
    assert_eq!(keys_to_ask(&frozen(), ALL), [key("a"), key("k")]);
    for not_frozen in [right(), merging()] {
        assert!(keys_to_ask(&not_frozen, ALL).is_empty());
    }
}

#[test]
fn a_frozen_range_asks_after_each_bound() {
    assert!(!ask_is_due(10, None, 18, 9, ALL));
    assert!(ask_is_due(10, None, 19, 9, ALL));
    assert!(!ask_is_due(10, Some(19), 27, 9, ALL));
    assert!(ask_is_due(10, Some(19), 28, 9, ALL));
}

/// Without the first of the two the model shows no harm, but one snapshot more.
#[test]
fn nothing_from_below_a_merge_is_sent_and_nothing_from_there_joins() {
    type May = fn(u64, Option<u64>, Rules) -> bool;
    for may in [may_send as May, may_join] {
        assert!(may(11, None, ALL));
        assert!(!may(11, Some(12), ALL));
        assert!(may(12, Some(12), ALL));
    }
}

#[test]
fn a_range_has_ended_where_another_holds_its_start_key_at_a_higher_generation() {
    let whole = RangeDescriptor {
        end: key("z"),
        generation: 7,
        ..left()
    };
    assert!(merged_away(&right(), &whole));
    let older = RangeDescriptor {
        generation: 6,
        ..whole.clone()
    };
    let beside = RangeDescriptor {
        end: key("k"),
        ..whole
    };
    let itself = RangeDescriptor {
        generation: 7,
        ..right()
    };
    for other in [older, beside, itself] {
        assert!(!merged_away(&right(), &other));
    }
}
