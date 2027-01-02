//! The log of a program: one line for each event, on the standard error output (D-299).
//!
//! A line has the time in UTC, a level and a text. [`start_log`] shows what the crates of this workspace
//! say through `tracing`, the trace among it, and [`say`] writes the program's own lines. Where the output
//! is closed or its disk is full a line is lost, and the program goes on. Where it is a pipe that is full,
//! the thread that writes stands until somebody reads: a node stands with it, and the others elect another
//! leader. The watch never writes itself ([`Watch`](super::Watch)), so it still ends the process where a call
//! to the disk hangs.

use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::fmt::{self, Write as _};
use std::io::Write as _;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use tracing::field::{Field, Visit};
use tracing::level_filters::LevelFilter;
use tracing::{Event, Level, Metadata, Subscriber, span};

use super::RealClock;
use crate::{Clock, Instant, TraceEvent, WallTime};

/// The level of a trace event in the log. An operator needs what is above [`Level::DEBUG`].
pub(super) fn level(event: &TraceEvent) -> Level {
    match event {
        TraceEvent::RaftServerFailed { .. } | TraceEvent::FlusherFailed { .. } => Level::ERROR,
        TraceEvent::LongStep { .. }
        | TraceEvent::PeerUnreachable { .. }
        // For one that breaks again each time it is the only sign (D-328).
        | TraceEvent::PeerConnectionBroken { .. }
        // An address in the configuration or in `NODE` is another node's (D-311).
        | TraceEvent::NodeElsewhere { .. }
        | TraceEvent::NodeOlder { .. }
        | TraceEvent::NodeTwoStores { .. }
        | TraceEvent::RaftQuorumLost { .. }
        // Only the first of a range, by `ReadsRefused`.
        | TraceEvent::RaftReadsFull { .. }
        // It is never sent, and a node says it once for a range and a receiver (D-329).
        | TraceEvent::RaftMessageTooLarge { .. }
        | TraceEvent::RaftRefused { .. }
        | TraceEvent::RaftReplicaRefused { .. }
        | TraceEvent::RaftReseeded { .. }
        | TraceEvent::OpenRefused { .. }
        | TraceEvent::EngineQuiesced { .. }
        // The disk is slower than the writers, and the writers wait (D-331).
        | TraceEvent::EngineFull { .. }
        | TraceEvent::SstDropped { .. } => Level::WARN,
        // A copy of a whole range came from its leader, since this node was away for long.
        TraceEvent::RaftSnapshot { taken: false, .. }
        // The server answers nobody until its old engine has ended what it was at (D-303).
        | TraceEvent::EngineRetired { .. }
        | TraceEvent::EngineHasRoom { .. }
        | TraceEvent::EngineWaitGivenUp { .. }
        // Who the node is, or what it waits for (D-306).
        | TraceEvent::NodeIs { .. }
        | TraceEvent::NodeWaits { .. }
        // For what a new disk waits that takes a lost one's place (D-323).
        | TraceEvent::NodeReplaceWaits { .. }
        // Whether another node's disk may be replaced now (D-320).
        | TraceEvent::NodeUnsettled { loud: true, .. }
        | TraceEvent::PeerReached { .. }
        | TraceEvent::RaftLeader { .. }
        | TraceEvent::RaftReseedSettled { .. }
        | TraceEvent::RaftVotesAgain { .. }
        | TraceEvent::RangesRestated { .. }
        | TraceEvent::RangeCreated { .. }
        | TraceEvent::RangeSplit { .. }
        | TraceEvent::RangeMerged { .. }
        | TraceEvent::RangeRemoved { .. }
        | TraceEvent::NodeAdded { .. }
        | TraceEvent::NodeRemoved { .. } => Level::INFO,
        // `DiskCallHangs` among them: the watch writes a line of its own before the process ends.
        _ => Level::DEBUG,
    }
}

/// How long a range has to refuse no read before the log says that it has stopped. A range that gets more
/// reads than it can hold refuses some in each round and takes others, which is no new beginning.
const QUIET: Duration = Duration::from_secs(10);

/// The ranges that refuse reads just now, since too many wait there (`RaftReadsFull`).
///
/// The trace has an event for each refused read, and there can be thousands in a second. A line for each
/// would bury the log and hold up the node, which writes them itself. So the first of a range is a warning,
/// the ones after it are details, and one line more says how many they were once there has been none for
/// [`QUIET`]. That line comes with one of the node's next events, though not with those of the network, so
/// it can come late. Its seconds are right then too.
// D-295
#[derive(Default)]
pub(super) struct ReadsRefused(Mutex<BTreeMap<(u64, u64), Refused>>);

struct Refused {
    first: Instant,
    last: Instant,
    reads: u64,
}

impl ReadsRefused {
    /// The level of `event`, which comes at `now`, and the lines that come before it.
    pub(super) fn level(&self, now: Instant, event: &TraceEvent) -> (Level, Vec<String>) {
        let mut ranges = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let mut ended = Vec::new();
        ranges.retain(|(server, range), refused| {
            let Refused { first, last, reads } = *refused;
            let quiet = now.checked_duration_since(last).unwrap_or_default();
            if quiet < QUIET {
                return true;
            }
            ended.push(format!(
                "server {server} has refused no read of range {range} for {} s: they were {reads} in {:.1} s",
                quiet.as_secs(),
                (last - first).as_secs_f64()
            ));
            false
        });
        let mut level = level(event);
        if let TraceEvent::RaftReadsFull { server, range, .. } = event {
            match ranges.entry((*server, *range)) {
                Entry::Vacant(begins) => {
                    let (first, last) = (now, now);
                    let reads = 1;
                    begins.insert(Refused { first, last, reads });
                }
                Entry::Occupied(mut goes_on) => {
                    let refused = goes_on.get_mut();
                    refused.last = refused.last.max(now);
                    refused.reads += 1;
                    level = Level::DEBUG;
                }
            }
        }
        (level, ended)
    }
}

/// What the log says in words before `event`, at the event's own level: a person has something to do.
// D-311
pub(super) fn words(event: &TraceEvent) -> Option<String> {
    match event {
        TraceEvent::NodeElsewhere {
            thought,
            at,
            answers,
            ..
        } => Some(format!(
            "node {thought} was thought to be at {at}, and node {answers} answers there"
        )),
        TraceEvent::NodeOlder {
            answers,
            at,
            start,
            known,
            ..
        } => Some(format!(
            "node {answers} at {at} runs on an older copy of its disk: its start there is number {start}, \
             and number {known} was heard before"
        )),
        TraceEvent::NodeTwoStores {
            of,
            at,
            count,
            store,
            kept_count,
            kept,
            ..
        } => Some(format!(
            "node {of} has another store by what {at} says: its store number {count} is {store:016x}, and here \
             its store number {kept_count} is {kept:016x}"
        )),
        TraceEvent::NodeUnsettled {
            node,
            ranges: Some(ranges),
            ..
        } => Some(match ranges {
            0 => format!("node {node} is settled"),
            1 => format!("node {node} waits for its word in 1 range"),
            _ => format!("node {node} waits for its word in {ranges} ranges"),
        }),
        _ => None,
    }
}

/// Writes the events of `ananke`'s crates to the standard error output from now on, those at `most` and
/// the graver ones. It holds for the whole process, and only the first call counts.
pub fn start_log(most: Level) {
    // An error says that there is one already.
    let _ = tracing::subscriber::set_global_default(Log { most, say });
}

/// Writes one line of the log. `text` is one line: a line break in it becomes a space.
pub fn say(level: Level, text: &str) {
    let time = stamp(RealClock::new().wall());
    let line = format!("{time} {level:<5} {}\n", text.replace('\n', " "));
    let _ = std::io::stderr().lock().write_all(line.as_bytes());
}

pub(super) struct Log<S> {
    pub(super) most: Level,
    /// Where a line goes: [`say`].
    pub(super) say: S,
}

/// The program has no spans, so there is nothing to keep of one.
impl<S: Fn(Level, &str) + Send + Sync + 'static> Subscriber for Log<S> {
    fn enabled(&self, of: &Metadata<'_>) -> bool {
        of.is_event() && *of.level() <= self.most && of.target().starts_with("ananke")
    }

    fn max_level_hint(&self) -> Option<LevelFilter> {
        Some(LevelFilter::from_level(self.most))
    }

    fn event(&self, event: &Event<'_>) {
        let mut text = Text(String::new());
        event.record(&mut text);
        (self.say)(*event.metadata().level(), &text.0);
    }

    fn new_span(&self, _: &span::Attributes<'_>) -> span::Id {
        span::Id::from_u64(1)
    }

    fn record(&self, _: &span::Id, _: &span::Record<'_>) {}

    fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}

    fn enter(&self, _: &span::Id) {}

    fn exit(&self, _: &span::Id) {}
}

/// The fields of an event as a text. A message and an event of the trace need no name in front.
struct Text(String);

impl Visit for Text {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        if !self.0.is_empty() {
            self.0.push(' ');
        }
        let _ = match field.name() {
            "message" | "event" => write!(self.0, "{value:?}"),
            name => write!(self.0, "{name}={value:?}"),
        };
    }
}

/// `time` in UTC to the millisecond, as RFC 3339 has it.
fn stamp(time: WallTime) -> String {
    let millis = time.as_unix_nanos() / 1_000_000;
    let (seconds, millis) = (millis / 1_000, millis % 1_000);
    let (days, second) = (seconds / 86_400, seconds % 86_400);
    let (year, month, day) = date(days);
    let (hour, minute, second) = (second / 3_600, second / 60 % 60, second % 60);
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{millis:03}Z")
}

/// The date `days` after the first of January 1970. It counts in years that begin with March, so that the
/// day of a leap year is the last one, and in eras of 400 years, which all have the same number of days.
fn date(days: u64) -> (u64, u64, u64) {
    let days = days + 719_468;
    let (era, day) = (days / 146_097, days % 146_097);
    let year = (day - day / 1_460 + day / 36_524 - day / 146_096) / 365;
    let day = day - (365 * year + year / 4 - year / 100);
    let month = (5 * day + 2) / 153;
    let first = (153 * month + 2) / 5;
    let (month, next) = if month < 10 {
        (month + 3, 0)
    } else {
        (month - 9, 1)
    };
    (era * 400 + year + next, month, day - first + 1)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::super::RealEnv;
    use super::*;

    /// Range 7 refuses 1,000 reads in a second, and range 8 one in between. Range 7 refuses one more later, and
    /// so does range 8 after it has been quiet for long. What the log has is the first of each beginning, and
    /// a line for each range once it has refused none for ten seconds, with the next event that comes.
    // D-295
    #[test]
    fn a_range_that_refuses_reads_is_told_as_it_begins_and_as_it_has_stopped() {
        let lines = Arc::new(Mutex::new(Vec::new()));
        let kept = Arc::clone(&lines);
        let say = move |level: Level, text: &str| {
            let mut kept = kept.lock().unwrap_or_else(PoisonError::into_inner);
            kept.push(format!("{level} {text}"));
        };
        let log = Log {
            most: Level::INFO,
            say,
        };
        tracing::subscriber::with_default(log, || {
            RealEnv::run(|env| async move {
                let at = |ms: u64| Instant::from_nanos((5_000 + ms) * 1_000_000);
                let (server, waiting) = (1, 4_096);
                let full = |ms, range| {
                    let event = TraceEvent::RaftReadsFull {
                        server,
                        range,
                        waiting,
                    };
                    env.trace_at(at(ms), event);
                };
                let other = |ms| env.trace_at(at(ms), TraceEvent::RangeReplicaCreated { range: 7 });
                for ms in 0..1_000 {
                    full(ms, 7);
                    if ms == 500 {
                        full(ms, 8);
                    }
                }
                full(9_500, 7);
                other(10_499);
                other(12_000);
                other(19_499);
                full(20_000, 8);
                other(30_000);
            });
        });
        let begins =
            |range| format!("WARN RaftReadsFull {{ server: 1, range: {range}, waiting: 4096 }}");
        let stopped = |range, quiet, reads, time| {
            format!(
                "INFO server 1 has refused no read of range {range} for {quiet} s: they were {reads} in {time} s"
            )
        };
        let expected = [
            begins(7),
            begins(8),
            stopped(8, 11, 1, "0.0"),
            stopped(7, 10, 1_001, "9.5"),
            begins(8),
            stopped(8, 10, 1, "0.0"),
        ];
        assert_eq!(*lines.lock().expect("the lines"), expected);
    }

    #[test]
    fn a_failure_is_an_error_and_what_a_node_holds_is_told() {
        let error = String::new();
        let flusher = TraceEvent::FlusherFailed { error };
        assert_eq!(level(&flusher), Level::ERROR);
        let reason = String::new();
        let failed = TraceEvent::RaftServerFailed { server: 1, reason };
        assert_eq!(level(&failed), Level::ERROR);
        let reason = String::new();
        let lost = TraceEvent::RaftRefused { server: 1, reason };
        assert_eq!(level(&lost), Level::WARN);
        let never_sent = TraceEvent::RaftMessageTooLarge {
            server: 1,
            range: 2,
            to: 3,
            len: 16 << 20,
        };
        assert_eq!(level(&never_sent), Level::WARN);
        let dir = std::path::PathBuf::from("engine");
        // D-331: that the writers wait is a warning, and that they go on is not.
        let (full, memtables) = (dir.clone(), 4);
        let full = TraceEvent::EngineFull {
            dir: full,
            memtables,
        };
        assert_eq!(level(&full), Level::WARN);
        let waited = Duration::from_secs(1);
        let goes_on = TraceEvent::EngineHasRoom {
            dir: dir.clone(),
            waited,
        };
        assert_eq!(level(&goes_on), Level::INFO);
        let given_up = TraceEvent::EngineWaitGivenUp {
            dir: dir.clone(),
            waited,
        };
        assert_eq!(level(&given_up), Level::INFO);
        assert_eq!(level(&TraceEvent::EngineRetired { dir }), Level::INFO);
        let (ranges, departed) = (Vec::new(), Vec::new());
        let restated = TraceEvent::RangesRestated {
            ranges,
            run: 1,
            departed,
        };
        assert_eq!(level(&restated), Level::INFO);
        for (taken, told) in [(false, Level::INFO), (true, Level::DEBUG)] {
            let copy = TraceEvent::RaftSnapshot {
                server: 1,
                range: 2,
                last_index: 3,
                last_term: 1,
                taken,
            };
            assert_eq!(level(&copy), told);
        }
        assert_eq!(
            level(&TraceEvent::RangeReplicaCreated { range: 7 }),
            Level::DEBUG
        );
    }

    /// A second store under a node's number is a warning in words, which name each store with its number, and
    /// the event itself follows.
    // D-314
    #[test]
    fn a_second_store_of_a_number_is_told_in_words() {
        let lines = Arc::new(Mutex::new(Vec::new()));
        let kept = Arc::clone(&lines);
        let say = move |level: Level, text: &str| {
            let mut kept = kept.lock().unwrap_or_else(PoisonError::into_inner);
            kept.push(format!("{level} {text}"));
        };
        let most = Level::INFO;
        tracing::subscriber::with_default(Log { most, say }, || {
            RealEnv::run(|env| async move {
                let event = TraceEvent::NodeTwoStores {
                    node: 2,
                    of: 3,
                    at: "10.0.0.1:7101".parse().expect("an address"),
                    count: 5,
                    store: 0x2a,
                    kept_count: 4,
                    kept: 0x1b,
                };
                env.trace_at(Instant::from_nanos(1), event);
            });
        });
        let expected = [
            "WARN node 3 has another store by what 10.0.0.1:7101 says: its store number 5 is \
             000000000000002a, and here its store number 4 is 000000000000001b",
            "WARN NodeTwoStores { node: 2, of: 3, at: 10.0.0.1:7101, count: 5, store: 42, \
             kept_count: 4, kept: 27 }",
        ];
        assert_eq!(*lines.lock().expect("the lines"), expected);
    }

    #[test]
    fn whether_a_node_is_settled_is_told_in_words() {
        let lines = Arc::new(Mutex::new(Vec::new()));
        let kept = Arc::clone(&lines);
        let say = move |level: Level, text: &str| {
            let mut kept = kept.lock().unwrap_or_else(PoisonError::into_inner);
            kept.push(format!("{level} {text}"));
        };
        let most = Level::INFO;
        tracing::subscriber::with_default(Log { most, say }, || {
            RealEnv::run(|env| async move {
                let said = [
                    (Some(41), true),
                    (Some(40), false),
                    (None, false),
                    (Some(1), true),
                    (Some(0), true),
                ];
                for (at, (ranges, loud)) in said.into_iter().enumerate() {
                    let node = 3;
                    let event = TraceEvent::NodeUnsettled { node, ranges, loud };
                    env.trace_at(Instant::from_nanos(at as u64 + 1), event);
                }
            });
        });
        let expected = [
            "INFO node 3 waits for its word in 41 ranges",
            "INFO NodeUnsettled { node: 3, ranges: Some(41), loud: true }",
            "INFO node 3 waits for its word in 1 range",
            "INFO NodeUnsettled { node: 3, ranges: Some(1), loud: true }",
            "INFO node 3 is settled",
            "INFO NodeUnsettled { node: 3, ranges: Some(0), loud: true }",
        ];
        assert_eq!(*lines.lock().expect("the lines"), expected);
    }

    #[test]
    fn a_time_is_written_as_the_calendar_has_it() {
        for (seconds, text) in [
            (0, "1970-01-01T00:00:00.007Z"),
            (951_782_399, "2000-02-28T23:59:59.007Z"),
            (951_782_400, "2000-02-29T00:00:00.007Z"),
            (1_000_000_000, "2001-09-09T01:46:40.007Z"),
            (1_798_761_599, "2026-12-31T23:59:59.007Z"),
            (4_107_542_400, "2100-03-01T00:00:00.007Z"),
        ] {
            let time = WallTime::from_unix_nanos(seconds * 1_000_000_000 + 7_000_000);
            assert_eq!(stamp(time), text);
        }
    }
}
