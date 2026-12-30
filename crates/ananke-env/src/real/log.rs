//! The log of a program: one line for each event, on the standard error output (D-299).
//!
//! A line has the time in UTC, a level and a text. [`start_log`] shows what the crates of this workspace
//! say through `tracing`, the trace among it, and [`say`] writes the program's own lines. Where the output
//! is closed or its disk is full a line is lost, and the program goes on. Where it is a pipe that is full,
//! the thread that writes stands until somebody reads: a node stands with it, and the others elect another
//! leader. The watch never writes itself ([`Watch`](super::Watch)), so it still ends the process where a call
//! to the disk hangs.

use std::fmt::{self, Write as _};
use std::io::Write as _;

use tracing::field::{Field, Visit};
use tracing::level_filters::LevelFilter;
use tracing::{Event, Level, Metadata, Subscriber, span};

use super::RealClock;
use crate::{Clock, TraceEvent, WallTime};

/// The level of a trace event in the log. An operator needs what is above [`Level::DEBUG`].
pub(super) fn level(event: &TraceEvent) -> Level {
    match event {
        TraceEvent::RaftServerFailed { .. } | TraceEvent::FlusherFailed { .. } => Level::ERROR,
        TraceEvent::LongStep { .. }
        | TraceEvent::PeerUnreachable { .. }
        | TraceEvent::RaftQuorumLost { .. }
        | TraceEvent::RaftRefused { .. }
        | TraceEvent::RaftReplicaRefused { .. }
        | TraceEvent::RaftReseeded { .. }
        | TraceEvent::OpenRefused { .. }
        | TraceEvent::EngineQuiesced { .. }
        | TraceEvent::SstDropped { .. } => Level::WARN,
        // A copy of a whole range came from its leader, since this node was away for long.
        TraceEvent::RaftSnapshot { taken: false, .. }
        // The server answers nobody until its old engine has ended what it was at (D-303).
        | TraceEvent::EngineRetired { .. }
        | TraceEvent::PeerReached { .. }
        | TraceEvent::RaftLeader { .. }
        | TraceEvent::RaftReseedSettled { .. }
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

/// Writes the events of `ananke`'s crates to the standard error output from now on, those at `most` and
/// the graver ones. It holds for the whole process, and only the first call counts.
pub fn start_log(most: Level) {
    // An error says that there is one already.
    let _ = tracing::subscriber::set_global_default(Log { most });
}

/// Writes one line of the log. `text` is one line: a line break in it becomes a space.
pub fn say(level: Level, text: &str) {
    let time = stamp(RealClock::new().wall());
    let line = format!("{time} {level:<5} {}\n", text.replace('\n', " "));
    let _ = std::io::stderr().lock().write_all(line.as_bytes());
}

struct Log {
    most: Level,
}

/// The program has no spans, so there is nothing to keep of one.
impl Subscriber for Log {
    fn enabled(&self, of: &Metadata<'_>) -> bool {
        of.is_event() && *of.level() <= self.most && of.target().starts_with("ananke")
    }

    fn max_level_hint(&self) -> Option<LevelFilter> {
        Some(LevelFilter::from_level(self.most))
    }

    fn event(&self, event: &Event<'_>) {
        let mut text = Text(String::new());
        event.record(&mut text);
        say(*event.metadata().level(), &text.0);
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
    use super::*;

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
        let dir = "engine".into();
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
