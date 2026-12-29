//! The order in which the `apply` task does its jobs, on the task itself and with no simulator:
//! a job here is over at once, and its end brings the jobs that came while it was done.
//!
//! A job is written as a word: `t3` is a take of range 3, `e3.7` its entry 7, `r3` its compaction
//! record, `c3` its collection, `a3<4` the question for the core of range 4 before range 3's merge,
//! and `m3<4` that merge. `p3` is the marker behind an install that brought range 3 past a merge, and
//! `h4>3` the word that range 4 is through, for the install of range 3 that ends its replica.
// D-278: a node does what waits between two takes.

use std::collections::BTreeMap;
use std::pin::pin;
use std::sync::Mutex;
use std::task::{Context, Poll, Waker};

use ananke_env::RangeState;
use ananke_raft::queue::Queue;
use ananke_raft::types::{Entry, Payload, ServerId};
use bytes::Bytes;

use super::super::{Applier, ApplyJob, ApplyWork, Boxed, apply};
use crate::collection::Collection;
use crate::descriptor::RangeDescriptor;
use crate::range::RangeId;
use crate::range_variant::{RangeVariant, RangeVariants};
use crate::variant::NodeVariants;

fn entry(index: u64) -> Entry {
    Entry {
        term: 1,
        index,
        payload: Payload::Noop,
    }
}

/// The job that `word` names.
fn job(word: &str) -> ApplyJob {
    let number = |text: &str| -> u64 { text.parse().expect("a number") };
    let (kind, rest) = word.split_at(1);
    let (range, more) = match rest.split_once(['.', '<', '>']) {
        Some((range, more)) => (number(range), Some(number(more))),
        None => (number(rest), None),
    };
    let more = || more.expect("a second number");
    let work = match kind {
        "t" => ApplyWork::Take,
        "r" => ApplyWork::Record,
        "e" => ApplyWork::Entries(vec![entry(more())]),
        "a" => ApplyWork::AsksForRight {
            right: RangeId(more()),
            at: 9,
        },
        "m" => ApplyWork::Merge {
            entry: entry(9),
            right: RangeId(more()),
            held: true,
        },
        "p" => ApplyWork::PastTheMerge,
        "h" => ApplyWork::HeldForInstall {
            range: RangeId(more()),
            from: ServerId(1),
        },
        "c" => ApplyWork::Collect(Box::new(Collection::Appended {
            descriptor: RangeDescriptor {
                range: RangeId(range),
                start: Bytes::new(),
                end: Bytes::new(),
                generation: 1,
                voters: Vec::new(),
                state: RangeState::Live,
                since: 0,
            },
            incarnation: 1,
        })),
        _ => panic!("no such job: {word}"),
    };
    ApplyJob {
        range: RangeId(range),
        work,
    }
}

/// The word for `job`.
fn word(job: &ApplyJob) -> String {
    let range = job.range.0;
    match &job.work {
        ApplyWork::Take => format!("t{range}"),
        ApplyWork::Record => format!("r{range}"),
        ApplyWork::Entries(entries) => format!("e{range}.{}", entries[0].index),
        ApplyWork::AsksForRight { right, .. } => format!("a{range}<{}", right.0),
        ApplyWork::Merge { right, .. } => format!("m{range}<{}", right.0),
        ApplyWork::Collect(_) => format!("c{range}"),
        ApplyWork::PastTheMerge => format!("p{range}"),
        ApplyWork::HeldForInstall { range: by, .. } => format!("h{range}>{}", by.0),
    }
}

/// Writes down each job, and queues what comes while it is done.
struct Writes<'a> {
    jobs: &'a Queue<ApplyJob>,
    comes: BTreeMap<&'a str, &'a str>,
    done: Mutex<Vec<String>>,
}

impl Applier for Writes<'_> {
    fn run(&self, job: ApplyJob) -> Boxed<'_, ()> {
        let word = word(&job);
        for next in self
            .comes
            .get(&*word)
            .into_iter()
            .flat_map(|w| w.split(' '))
        {
            self.jobs.push(self::job(next));
        }
        self.done.lock().expect("the list").push(word);
        Box::pin(async {})
    }
}

/// The order in which the task does `queued`, with `comes` for the jobs that come while another
/// one is done.
fn order_with(queued: &str, comes: &[(&str, &str)], ranges: RangeVariants) -> String {
    let jobs = Queue::new();
    for word in queued.split(' ') {
        jobs.push(job(word));
    }
    let writes = Writes {
        jobs: &jobs,
        comes: comes.iter().copied().collect(),
        done: Mutex::default(),
    };
    let mut cx = Context::from_waker(Waker::noop());
    {
        let mut task = pin!(apply(&jobs, &writes, NodeVariants::correct(), ranges));
        assert_eq!(task.as_mut().poll(&mut cx), Poll::Pending, "it waits");
        jobs.close();
        assert_eq!(task.as_mut().poll(&mut cx), Poll::Ready(()), "it ends");
    }
    let done = writes.done.lock().expect("the list");
    done.join(" ")
}

fn order(queued: &str, comes: &[(&str, &str)]) -> String {
    order_with(queued, comes, RangeVariants::correct())
}

/// Seven takes in a row, with entries between them, behind them and in their own ranges. After the
/// first take come all the entries that wait, in their order, and then the second take. An entry
/// that comes while a take is on is done before the next one.
#[test]
fn what_waits_comes_between_two_takes() {
    let queued = "e9.1 t1 e8.1 t2 e1.5 t3 t4 e4.2 t5 t6 t7 e9.2 e7.3";
    assert_eq!(
        order(queued, &[]),
        "e9.1 t1 e8.1 e1.5 e4.2 e9.2 e7.3 t2 t3 t4 t5 t6 t7"
    );
    assert_eq!(
        order(queued, &[("t2", "e8.2 e2.9"), ("t5", "e6.4")]),
        "e9.1 t1 e8.1 e1.5 e4.2 e9.2 e7.3 t2 e8.2 e2.9 t3 t4 t5 e6.4 t6 t7"
    );
}

/// A range has four of the jobs that wait done before the next take. Its others keep their places. What
/// stands before that take goes before it, behind what the other ranges have waiting, and what stands
/// behind it has its turn after it. So the long line of one range lets every take through.
#[test]
fn a_range_has_four_of_its_jobs_done_before_the_next_take() {
    assert_eq!(
        order("t1 t2 e5.1 e5.2 e5.3 e5.4 e5.5 e5.6 e6.1 t3 e5.7", &[]),
        "t1 e5.1 e5.2 e5.3 e5.4 e6.1 t2 e5.5 e5.6 e5.7 t3"
    );
    assert_eq!(
        order("t1 e5.1 e5.2 e5.3 e5.4 e5.5 t2 e5.6 e6.1", &[]),
        "t1 e5.1 e5.2 e5.3 e5.4 e6.1 e5.5 t2 e5.6"
    );
    let line = |from: u64, to: u64| {
        let words: Vec<String> = (from..=to).map(|index| format!("e5.{index}")).collect();
        words.join(" ")
    };
    assert_eq!(
        order(&format!("t1 t2 t3 t4 {}", line(1, 40)), &[]),
        format!(
            "t1 {} t2 {} t3 {} t4 {}",
            line(1, 4),
            line(5, 8),
            line(9, 12),
            line(13, 40)
        )
    );
}

/// Without the limit every job that waits goes before the next take, but for a merge that waits for
/// the range that it takes in and what stands behind it (`WholeLineBeforeATake`).
#[test]
fn without_the_limit_a_range_has_its_whole_line_done_before_the_next_take() {
    let whole = RangeVariants::of(&[RangeVariant::WholeLineBeforeATake]);
    assert_eq!(
        order_with(
            "t1 t2 e5.1 e5.2 e5.3 e5.4 e5.5 e5.6 e6.1 t3 e5.7",
            &[],
            whole
        ),
        "t1 e5.1 e5.2 e5.3 e5.4 e5.5 e5.6 e6.1 e5.7 t2 t3"
    );
    let queued = "t5 t1 t2 c2 m1<2 e1.8 t7";
    assert_eq!(order_with(queued, &[], whole), queued);
}

/// The jobs of a range keep their order also where it has had its four: the marker behind an install
/// comes before the entries that the new core names, and the word that a range is through behind the
/// entries that stood before it.
#[test]
fn the_jobs_of_a_range_keep_their_order_over_the_limit() {
    assert_eq!(
        order("t5 t1 e1.1 e1.2 e1.3 e1.4 p1 e1.9", &[]),
        "t5 e1.1 e1.2 e1.3 e1.4 t1 p1 e1.9"
    );
    assert_eq!(
        order("t5 t1 e1.1 e1.2 e1.3 e1.4 e1.5 h1>6 e6.1", &[]),
        "t5 e1.1 e1.2 e1.3 e1.4 e6.1 t1 e1.5 h1>6"
    );
}

/// A merge passes no job of the range that it takes in but its takes. So where that range has had its
/// four and others wait, the merge stays behind them, and the entries behind it stay with it.
#[test]
fn a_merge_stays_behind_the_jobs_of_the_range_that_it_takes_in() {
    assert_eq!(
        order("t5 e2.1 e2.2 e2.3 e2.4 e2.5 m1<2 e1.10 e6.1", &[]),
        "t5 e2.1 e2.2 e2.3 e2.4 e6.1 e2.5 m1<2 e1.10"
    );
    assert_eq!(
        order("t5 e2.1 e2.2 e2.3 e2.4 e2.5 t6 e1.8 m1<2 e1.10 t7", &[]),
        "t5 e2.1 e2.2 e2.3 e2.4 e1.8 e2.5 t6 m1<2 e1.10 t7"
    );
}

/// The node as it was takes the seven one straight after the other (`TakesInARow`).
#[test]
fn takes_in_a_row_keep_the_order_in_which_the_jobs_came() {
    let queued = "e9.1 t1 e8.1 t2 e1.5 t3 t4 e4.2 t5 t6 t7 e9.2 e7.3 r1 c2 a1<2 m1<2";
    let found = RangeVariants::of(&[RangeVariant::TakesInARow]);
    assert_eq!(order_with(queued, &[], found), queued);
}

/// A take that comes while the jobs of the last one are done is not held up by what comes behind
/// it: it begins once the jobs that waited at the end of the last take are done. So entries that
/// never end starve no take.
#[test]
fn a_take_waits_for_no_job_that_came_after_the_last_one_ended() {
    assert_eq!(
        order("t1 e1.1 e2.1", &[("e1.1", "t3 e3.1 t4 e4.1")]),
        "t1 e1.1 e2.1 t3 e3.1 e4.1 t4"
    );
    // Each entry brings the next one, forty of them. Every take waits for one.
    let entries: Vec<String> = (1..=40).map(|index| format!("e5.{index}")).collect();
    let mut comes: Vec<(&str, &str)> = entries.windows(2).map(|two| (&*two[0], &*two[1])).collect();
    comes.push(("t1", "e6.1"));
    let done = order("t1 t2 e5.1 t3 t4", &comes);
    assert!(
        done.starts_with("t1 e5.1 e6.1 t2 e5.2 t3 e5.3 t4 e5.4 e5.5"),
        "{done}"
    );
}

/// The order to delete a replica stays behind the take of its own range, waits for no other, and
/// holds up nothing that stands behind it.
#[test]
fn a_collection_stays_behind_the_takes_of_its_own_range_alone() {
    assert_eq!(
        order("t1 t2 t3 c3 e4.1 c1 t5 e5.1", &[]),
        "t1 e4.1 c1 e5.1 t2 t3 c3 t5"
    );
}

/// The word that a range is through, for an install that ends its replica, does as that order: it
/// stays behind the take of its own range, behind the entries that stood before it, and alone.
#[test]
fn the_word_that_a_range_is_through_stays_behind_the_takes_of_that_range_alone() {
    assert_eq!(
        order("t5 t1 t2 h2>6 h3>6 e1.4", &[]),
        "t5 h3>6 e1.4 t1 t2 h2>6"
    );
    assert_eq!(
        order("t1 t2 t3 e3.7 h3>2 e4.1 h1>4 t5 e5.1", &[]),
        "t1 e3.7 e4.1 h1>4 e5.1 t2 t3 h3>2 t5"
    );
}

/// The marker behind an install that brought a replica past a merge passes the take of its own
/// range, so it stays before the entries that the new core names behind it. The entries that the
/// core before the install had named stay before it.
#[test]
fn the_marker_past_a_merge_passes_every_take_and_stays_before_the_entries_behind_it() {
    assert_eq!(order("t5 t1 e1.7 p1 e1.9", &[]), "t5 e1.7 p1 e1.9 t1");
    assert_eq!(
        order("t5 t1 e1.8 p1 e1.10 t2 e1.11", &[]),
        "t5 e1.8 p1 e1.10 e1.11 t1 t2"
    );
    assert_eq!(
        order("t5 t1 e2.1", &[("e2.1", "p1 e1.10"), ("t1", "e1.11")]),
        "t5 e2.1 t1 p1 e1.10 e1.11"
    );
}

/// A merge, the question before it and a compaction record pass the takes that wait, those of the
/// range on the left and of the one on the right too, behind the entries that stood before them.
#[test]
fn a_merge_and_a_record_pass_the_takes_that_wait() {
    assert_eq!(
        order("t5 t1 t2 e1.8 a1<2 r2", &[("a1<2", "m1<2 e1.10")]),
        "t5 e1.8 a1<2 r2 t1 m1<2 e1.10 t2"
    );
    assert_eq!(
        order("t5 t1 t2 e2.7 m1<2 e1.10", &[]),
        "t5 e2.7 m1<2 e1.10 t1 t2"
    );
}
