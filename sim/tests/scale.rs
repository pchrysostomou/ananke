//! Nodes that hold many ranges and stand still (SHARD.md §12, Q12; D-273, D-274): what the rules on
//! their frames say, clause by clause on frames written by hand, and whole runs.

use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, Payload, TraceEvent};
use ananke_raft::apply::Command;
use ananke_raft::client::{Reply, Request, Response};
use ananke_raft::core::{Variant, Variants};
use ananke_raft::types::ServerId;
use ananke_shard::client::{CollectionRead, RangedRequest, RangedResponse};
use ananke_shard::range::RangeId;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::{NodeVariant, NodeVariants};
use ananke_sim::lean::lean;
use ananke_sim::raft::{self, TICK};
use ananke_sim::scale::{self, SentFrame, Shape, one_frame_a_tick};
use ananke_sim::{seeds, shard, sweep};
use bytes::Bytes;
use moirae_sched::Policy;

fn at(micros: u64) -> Instant {
    Instant::ZERO + Duration::from_micros(micros)
}

/// A frame that node `from` sent node `to` at `sent`, and that arrived 2 ms later.
fn frame(sent: u64, from: u64, to: u64, heartbeats: usize, answers: usize) -> SentFrame {
    SentFrame {
        at: at(sent),
        arrived: Some(at(sent + 2_000)),
        from,
        to,
        heartbeats,
        answers,
        others: Vec::new(),
        asked: None,
        bytes: 65 * heartbeats + 78 * answers,
    }
}

/// Five ticks of two nodes: node 1 leads two ranges and node 2 answers. In every second tick node
/// 1's frame has a heartbeat less, so it arrives a little earlier, and so does its answer leave.
fn right_frames() -> Vec<SentFrame> {
    let mut frames = Vec::new();
    for tick in 0..5 {
        let sent = tick * 10_000;
        let early = tick % 2;
        let mut heartbeats = frame(sent, 1, 2, 2, 0);
        heartbeats.arrived = Some(at(sent + 2_001 - early));
        frames.push(heartbeats);
        frames.push(frame(sent + 2_001 - early, 2, 1, 0, 2));
    }
    frames
}

/// What the rule says of `frames` once `change` has changed them. The frames are put into the order
/// of a trace again.
fn said(change: impl FnOnce(&mut Vec<SentFrame>)) -> Result<(), String> {
    let mut frames = right_frames();
    change(&mut frames);
    frames.sort_by_key(|frame| frame.at);
    one_frame_a_tick(&frames, TICK)
}

/// Two answers can be less than a tick apart, by the time that a heartbeat takes on the wire.
#[test]
fn the_answers_of_two_ticks_may_be_less_than_a_tick_apart() {
    let frames = right_frames();
    assert_eq!(
        frames[3].at.duration_since(frames[1].at),
        TICK - Duration::from_micros(1)
    );
    assert_eq!(said(|_| ()), Ok(()));
}

#[test]
fn a_second_frame_of_heartbeats_in_a_tick_breaks_the_rule() {
    // Nine tenths of a tick after the last one: a rule that asks for half a tick lets it by.
    let why = said(|frames| frames.push(frame(49_000, 1, 2, 1, 0))).unwrap_err();
    assert!(
        why.starts_with("node 1 sent node 2 two frames of heartbeats within one tick"),
        "{why}"
    );
}

/// The second answer comes a whole tick after the first and is still one too many: what counts is
/// that no heartbeat has come between them.
#[test]
fn a_second_frame_of_answers_to_one_heartbeat_breaks_the_rule() {
    let why = said(|frames| {
        frames.retain(|frame| frame.at < at(20_000));
        frames.push(frame(22_500, 2, 1, 0, 1));
    })
    .unwrap_err();
    assert!(
        why.starts_with("node 2 sent node 1 two frames of answers"),
        "{why}"
    );
    assert!(
        why.ends_with("no heartbeat of node 1 came between them"),
        "{why}"
    );
}

/// A heartbeat that came to another node or from another, or that never came, allows no answer.
#[test]
fn an_answer_is_asked_for_the_heartbeat_that_came_to_its_node() {
    let another = said(|frames| frames[4].from = 3).unwrap_err();
    assert!(
        another.starts_with("node 2 sent node 1 two frames of answers"),
        "{another}"
    );
    let elsewhere = said(|frames| frames[4].to = 3).unwrap_err();
    assert!(
        elsewhere.starts_with("node 2 sent node 1 two frames of answers"),
        "{elsewhere}"
    );
    let lost = said(|frames| frames[4].arrived = None).unwrap_err();
    assert!(
        lost.starts_with("node 2 sent node 1 two frames of answers"),
        "{lost}"
    );
}

/// What the first answers belong to can have been sent before the first of the frames.
#[test]
fn the_answers_of_the_first_tick_are_not_asked() {
    let two = |frames: &mut Vec<SentFrame>| {
        frames.push(frame(500, 2, 1, 0, 1));
        frames.push(frame(1_000, 2, 1, 0, 1));
    };
    assert_eq!(said(two), Ok(()));
}

/// A frame of both kinds counts as one of each, in each direction by itself.
#[test]
fn a_frame_of_both_kinds_counts_as_one_of_each() {
    let both = |frames: &mut Vec<SentFrame>| {
        for tick in 0..5 {
            frames.push(frame(tick * 10_000 + 1, 2, 1, 1, 0));
        }
    };
    assert_eq!(said(both), Ok(()));
    let why = said(|frames| {
        both(frames);
        frames.push(frame(24_000, 2, 1, 1, 1));
    })
    .unwrap_err();
    assert!(
        why.starts_with("node 2 sent node 1 two frames of heartbeats"),
        "{why}"
    );
}

#[test]
fn a_window_with_another_message_or_with_none_is_no_quiet_window() {
    let other = said(|frames| frames[6].others.push("vote-request")).unwrap_err();
    assert_eq!(
        other,
        format!(
            "the window is not quiet: node 1 sent node 2 a message of kind vote-request at {:?}",
            at(30_000)
        )
    );
    let none = one_frame_a_tick(&[], TICK).unwrap_err();
    assert_eq!(
        none,
        "the quiet window has no frame, so the rule was asked of nothing"
    );
}

/// Puts `event` at the end of the run, so into its quiet window.
fn ends_with(run: &mut scale::Report, event: TraceEvent) {
    let mut records = run.checked.records.to_vec();
    let mut last = records.last().expect("a record").clone();
    last.event = event;
    records.push(last);
    run.checked.records = records.into();
}

/// Where in the trace the first frame of the quiet window is that is as `is` asks.
fn first_frame(run: &scale::Report, is: impl Fn(&SentFrame) -> bool) -> usize {
    let frames = |one| scale::frames_in(std::slice::from_ref(one), run.quiet);
    let mut records = run.checked.records.iter();
    let first = records.position(|one| frames(one).iter().any(&is));
    first.expect("such a frame")
}

/// What the nodes' own tasks ask each other has a name, and an answer has that of its request. Two
/// of these go on in a cluster at rest. Any other one says that something still moves, and so does a
/// message that nobody can name.
// D-284
#[test]
fn a_request_of_a_nodes_own_task_is_named_and_only_two_go_on_at_rest() {
    let run = scale::run(0, Shape::of(10));
    let sent = &run.checked.records[first_frame(&run, |frame| frame.heartbeats > 0)];
    let request = |command| Request {
        client: 9,
        seq: 4,
        command,
    };
    let asked = |command| {
        let (range, generation) = (RangeId(0), 0);
        let request = request(command);
        let ranged = RangedRequest {
            range,
            generation,
            request,
        };
        ranged.encode()
    };
    let silent = CollectionRead {
        range: RangeId(7),
        generation: 2,
        asker: ServerId(1),
        request: request(Command::DescribeRange),
    };
    let answer = RangedResponse {
        range: RangeId(0),
        response: Response {
            client: 9,
            seq: 4,
            reply: Reply::NotLeader { leader: None },
        },
    };
    let says = |messages: &[&Bytes], name: &'static str, at_rest: bool| {
        let one = |message: &&Bytes| {
            let mut record = sent.clone();
            if let TraceEvent::MessageSent { payload, .. } = &mut record.event {
                *payload = Payload::Whole((*message).clone());
            }
            record
        };
        let records: Vec<TraceRecord> = messages.iter().map(one).collect();
        let frames = scale::frames_in(&records, run.quiet);
        assert_eq!(frames.len(), messages.len());
        for frame in &frames {
            assert_eq!(
                (&frame.others[..], frame.is_asked_at_rest()),
                (&[name][..], at_rest)
            );
        }
        let why = one_frame_a_tick(&frames, TICK).unwrap_err();
        assert!(
            why.contains(&format!("a message of kind {name} at")),
            "{why}"
        );
    };
    let (answer, silent) = (answer.encode(), silent.encode());
    says(
        &[&asked(Command::NodeSummary), &answer],
        "summary of a node",
        true,
    );
    says(&[&silent, &answer], "read of a silent replica", true);
    let refill = Command::Refill { node: 1, run: 3 };
    says(&[&asked(refill), &answer], "block of ids", false);
    says(&[&asked(Command::DescribeRange)], "command", false);
    says(&[&answer], "answer to nobody", false);
    says(&[&Bytes::from_static(b"\xffnothing")], "none", false);
}

/// Each clause of [`scale::Report::check`], asked of a right run in which one thing was changed.
#[test]
fn a_run_that_did_not_stand_still_is_seen() {
    let run = || scale::run(0, Shape::of(10));
    assert_eq!(run().check(), Ok(()));
    let said = |change: &dyn Fn(&mut scale::Report)| {
        let mut report = run();
        change(&mut report);
        report.check()
    };
    let has = |said: Result<(), String>, words: &str| {
        let why = said.expect_err(words);
        assert!(why.contains(words), "{why}");
    };
    has(
        said(&|run| run.led = None),
        "not every range had a leader after 10s",
    );
    has(
        said(&|run| run.registered = None),
        "not every node knew where each range is 60s after the last had its leader",
    );
    has(
        said(&|run| run.checked.clients.completed = 0),
        "no client got one operation done in 1s",
    );
    has(
        said(&|run| run.quiet.1 = run.quiet.0),
        "the quiet window has no frame, so the rule was asked of nothing",
    );
    let unsaid = said(&|run| {
        let mut records = run.checked.records.to_vec();
        let of_two = |one: &TraceRecord| {
            let to_one = |frames: &[(u64, u64)]| frames.iter().any(|(to, _)| *to == 1);
            matches!(&one.event, TraceEvent::NodeRound { server: 2, frames, .. } if to_one(frames))
        };
        let last = records.iter().rposition(of_two).expect("a round of node 2");
        records.remove(last);
        run.checked.records = records.into();
    });
    has(unsaid, "the rounds of node 2 in the quiet window made");
    let dropped = TraceEvent::RaftInboxDropped {
        server: 2,
        range: 7,
        kind: "heartbeat",
    };
    has(
        said(&|run| ends_with(run, dropped.clone())),
        "node 2 dropped a message of kind heartbeat for range 7 in the quiet window",
    );
    let led = TraceEvent::RaftLeader {
        server: 1,
        range: 7,
        term: 99,
        last_index: 0,
    };
    has(
        said(&|run| ends_with(run, led.clone())),
        "range 7 got a new leader in the quiet window: node 1",
    );
    let committed = TraceEvent::RaftCommit {
        server: 1,
        range: 7,
        term: 99,
        index: 1,
    };
    has(
        said(&|run| ends_with(run, committed.clone())),
        "the window is not quiet: RaftCommit { server: 1, range: 7",
    );
    let longer = said(&|run| {
        let (_, server) = run.checked.largest_follower_log();
        let entry = TraceEvent::RaftAppend {
            server,
            range: 1,
            index: run.shape.longest_log() + 1,
            entry_term: 1,
            hash: 0,
        };
        ends_with(run, entry);
    });
    has(
        longer,
        "held 121 entries of a log that it did not lead, over the bound of 120",
    );
    let twice = said(&|run| {
        let mut records = run.checked.records.to_vec();
        let mut copy = records[first_frame(run, |frame| frame.heartbeats > 0)].clone();
        copy.at += Duration::from_millis(1);
        copy.decided = copy.at;
        let place = records.partition_point(|one| one.at <= copy.at);
        records.insert(place, copy);
        run.checked.records = records.into();
    });
    has(twice, "two frames of heartbeats within one tick");
    // The rule on frames lets this one by.
    let unanswered = said(&|run| {
        let mut records = run.checked.records.to_vec();
        let answers = |frame: &SentFrame| frame.heartbeats == 0 && frame.answers > 0;
        records.remove(first_frame(run, answers));
        run.checked.records = records.into();
    });
    has(
        unanswered,
        "had 200 heartbeats and 199 answers in the quiet window, and not 200 of each",
    );
}

/// A whole trace and a lean one of the same run give the same frames and the same traffic.
#[test]
fn a_lean_trace_gives_the_same_frames() {
    let run = || {
        let report = scale::run(0, Shape::of(10));
        report.check().unwrap();
        (
            report.quiet_frames(),
            report.traffic(),
            report.led,
            report.registered,
        )
    };
    let whole = run();
    assert!(whole.0.len() > 1_000, "{} frames", whole.0.len());
    assert_eq!(whole, lean(run));
}

/// The switch adds the rounds to a run's records and changes nothing else in it: a node that traces
/// its rounds does what it does without.
// D-274
#[test]
fn a_run_is_the_same_with_its_rounds_and_without() {
    for seed in 0..4 {
        let run = |rounds| {
            let shape = Shape {
                rounds,
                ..Shape::of(10)
            };
            scale::run(seed, shape).checked.records.to_vec()
        };
        let (mut with, without) = (run(true), run(false));
        let all = with.len();
        with.retain(|one| !matches!(one.event, TraceEvent::NodeRound { .. }));
        assert!(all > with.len() + 1_000, "{} rounds", all - with.len());
        assert!(with == without, "seed {seed}: another run");
    }
}

/// A node that gives each message a frame of its own is seen on every seed, by the check on a
/// round's frames and before any other. With ten ranges it leads some four, so most of its ticks
/// have two heartbeats or more for one peer.
// D-274
#[test]
fn a_frame_for_each_message_breaks_the_rule_on_a_round() {
    let singly = NodeVariants::of(&[NodeVariant::FrameForEachMessage]);
    for said in sweep(seeds().min(20), |seed| {
        let run = scale::run_watched(seed, Shape::of(10), singly, |_, _| {});
        run.check()
    }) {
        let why = said.expect_err("a round with two frames for one peer");
        assert!(why.contains("a round of node "), "{why}");
        assert!(why.contains("over the "), "{why}");
    }
}

/// What a run of a test here says of itself: when the last range had its leader, when every node
/// knew where each range is, how many operations the clients got done, and how it was scheduled.
type Said = (Option<Instant>, Option<Instant>, u64, bool);

/// Runs `count` seeds with `ranges` ranges on lean traces and puts each to its checks. Some of them
/// have to have a uniform schedule, since only those are asked for the rule on frames.
fn stand_still(ranges: u64, count: u64) {
    let runs = sweep(count, |seed| {
        lean(|| -> Result<Said, String> {
            let report = scale::run(seed, Shape::of(ranges));
            report.check()?;
            let one = &report.checked;
            let uniform = one.policy == Policy::Uniform;
            Ok((
                report.led,
                report.registered,
                one.clients.completed,
                uniform,
            ))
        })
    });
    let runs: Vec<Said> = runs.into_iter().collect::<Result<_, _>>().unwrap();
    let uniform = runs.iter().filter(|run| run.3).count();
    println!(
        "{ranges} ranges, {count} seeds, {uniform} of them on a uniform schedule: the last leader \
         at {:?}, the last registration at {:?}, {:?} operations at the least",
        runs.iter().filter_map(|run| run.0).max(),
        runs.iter().filter_map(|run| run.1).max(),
        runs.iter().map(|run| run.2).min()
    );
    assert!(uniform > 0, "no seed was asked for the rule on frames");
}

/// A hundred ranges on a tenth of the seeds, and on twenty at least.
#[test]
fn a_hundred_ranges_stand_still() {
    stand_still(100, (seeds() / 10).max(20).min(seeds()));
}

/// A thousand ranges. A seed takes some twelve seconds, so there are few of them, and one at the
/// smallest tier.
#[test]
fn a_thousand_ranges_stand_still() {
    stand_still(1_000, (seeds() / 200).max(1));
}

/// The timer check asks after each record the replicas on which the answer can have changed, and no
/// other. This holds it against the walk over every replica, on runs of one group and of several,
/// correct ones and ones with a known fault, with each arm of the check left out in turn. That is
/// 28 walks for each of five runs of a seed, some 50 seconds of a processor, so it takes a
/// hundredth of a tier's seeds.
#[test]
fn the_timer_check_finds_what_a_walk_over_every_replica_finds() {
    let share = (seeds() / 100).max(4).min(seeds());
    let found = sweep(share, |seed| -> Result<usize, String> {
        let (node, range) = (NodeVariants::correct(), RangeVariants::correct());
        let resets = Variants::from(Variant::ResetTimerOnAnyRpc);
        let runs = [
            raft::run(seed, Variants::correct()),
            raft::run(seed, Variant::ResetTimerOnAnyRpc),
            raft::run_on_the_node(seed, Variants::correct(), node, range),
            raft::run_on_the_node(seed, resets, node, range),
            shard::run_of(seed, resets, node, range).checked,
        ];
        runs.iter().map(raft::Report::timer_readings_agree).sum()
    });
    let found: Vec<usize> = found.into_iter().collect::<Result<_, _>>().unwrap();
    let with_gaps = found.iter().filter(|gaps| **gaps > 0).count();
    println!(
        "timer check: {} gaps, the same by both readings, on {with_gaps} of {share} seeds",
        found.iter().sum::<usize>()
    );
    assert!(with_gaps > 0, "no gap to compare");
}
