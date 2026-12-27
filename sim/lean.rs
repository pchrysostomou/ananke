//! A run with a lean trace (D-NNN): what the simulator keeps of a frame in the place of its
//! bytes, how a scenario is run so, and what the checks read out of either kind of trace.
//!
//! Three readers take a lean trace: the timer check, check 13 ([`crate::answers`]) and the
//! rule on the stores' numbers ([`crate::resets`]). Everything else that reads a message
//! refuses one ([`ananke_env::REFUSED`]).

use std::cell::Cell;

use ananke_env::sim::TraceRecord;
use ananke_env::{Payload, Said, Summary, TraceEvent};
use ananke_raft::message::{Frame, Message, SnapshotStatus};
use ananke_raft::node::SINGLE_GROUP;
use bytes::Bytes;

use crate::raft::messages_of;

/// The kinds of a message ([`Message::kind`]), each at its number in a summary.
const KINDS: [&str; 9] = [
    "pre-vote",
    "pre-vote-response",
    "request-vote",
    "request-vote-response",
    "append-entries",
    "append-entries-response",
    "timeout-now",
    "install-snapshot",
    "install-snapshot-response",
];

/// The kind that a summary says `said` is of.
#[must_use]
pub fn kind_of(said: &Said) -> &'static str {
    KINDS.get(usize::from(said.kind)).copied().unwrap_or("none")
}

/// What a lean trace keeps of `frame`: the summary of its Raft messages. A client's packet, and
/// whatever else does not decode to the last message, keeps its bytes.
#[must_use]
pub fn sum_up(frame: &Bytes) -> Payload {
    let whole = || Payload::Whole(frame.clone());
    // The one-group frame is tried first, as `messages_of` does.
    let (named, frames): (_, Vec<(u64, Frame)>) = if let Ok(one) = Frame::decode(frame.clone()) {
        (None, vec![(SINGLE_GROUP, one)])
    } else if ananke_shard::is_ranged(frame) {
        return whole();
    } else {
        match ananke_shard::decode(frame) {
            Ok(batch) if batch.malformed == 0 => {
                let tagged = batch.messages.into_iter();
                let frames = tagged.map(|one| (one.range.get(), one.frame)).collect();
                (batch.to.map(|server| server.0), frames)
            }
            _ => return whole(),
        }
    };
    let said = frames.iter().map(|(range, frame)| said_of(*range, frame));
    let Some(said) = said.collect::<Option<Vec<_>>>() else {
        return whole();
    };
    Payload::Lean(Summary::new(frame.len(), named, &said))
}

fn said_of(range: u64, frame: &Frame) -> Option<Said> {
    let message = &frame.message;
    let kind = KINDS.iter().position(|kind| *kind == message.kind())?;
    Some(Said {
        range,
        from: frame.from.0,
        kind: u8::try_from(kind).ok()?,
        term: message.term(),
        resets: matches!(
            message,
            Message::AppendEntries { .. } | Message::InstallSnapshot { .. }
        ),
        store: match message {
            Message::AppendEntriesResponse { incarnation, .. }
            | Message::InstallSnapshotResponse {
                incarnation,
                status: SnapshotStatus::Installed,
                ..
            } => Some(*incarnation),
            _ => None,
        },
        stale: message.answers_an_earlier_term(),
    })
}

/// The messages of a frame that reset an election timer or may: each one's range, term and
/// kind. A whole trace gives them from the bytes, a lean one from the summary.
#[must_use]
pub fn from_leaders(payload: &Payload) -> Vec<(u64, u64, &'static str)> {
    match payload.summary() {
        Some(summary) => {
            let resets = summary.said().filter(|said| said.resets);
            resets
                .map(|said| (said.range, said.term, kind_of(&said)))
                .collect()
        }
        None => messages_of(payload)
            .iter()
            .map(|(range, message)| (*range, message.term(), message.kind()))
            .collect(),
    }
}

thread_local! {
    static LEAN: Cell<bool> = const { Cell::new(false) };
}

/// Runs `scenario` with a lean trace in every simulation that it configures on this thread.
pub fn lean<T>(scenario: impl FnOnce() -> T) -> T {
    struct Before(bool);
    impl Drop for Before {
        fn drop(&mut self) {
            LEAN.set(self.0);
        }
    }
    let _before = Before(LEAN.replace(true));
    scenario()
}

/// What [`SimConfig::lean`](ananke_env::sim::SimConfig) is to be: `None` outside [`lean`].
#[must_use]
pub fn chosen() -> Option<fn(&Bytes) -> Payload> {
    LEAN.get().then_some(sum_up as fn(&Bytes) -> Payload)
}

/// Where a run's whole trace and its lean one part: they are to have the same records but for
/// the polls and the messages' bytes, and a summary is to say of each message what the bytes do.
///
/// # Errors
///
/// The first record that differs, and how.
pub fn same_run(whole: &[TraceRecord], lean: &[TraceRecord]) -> Result<(), String> {
    let polled = |record: &&TraceRecord| matches!(record.event, TraceEvent::TaskPolled { .. });
    if let Some(poll) = lean.iter().find(polled) {
        return Err(format!("a lean trace has a poll: {poll:?}"));
    }
    let mut lean = lean.iter();
    for (index, one) in whole.iter().filter(|one| !polled(one)).enumerate() {
        let Some(other) = lean.next() else {
            return Err(format!(
                "the lean trace ends before record {index}: {one:?}"
            ));
        };
        let same = match (&one.event, &other.event) {
            (
                TraceEvent::MessageSent {
                    id,
                    from,
                    to,
                    payload,
                },
                TraceEvent::MessageSent {
                    id: i,
                    from: f,
                    to: t,
                    payload: kept,
                },
            ) => {
                let places =
                    (one.at, one.decided, one.node) == (other.at, other.decided, other.node);
                places && (id, from, to) == (i, f, t) && says_the_same(payload, kept)
            }
            _ => one == other,
        };
        if !same {
            return Err(format!("record {index} differs: {one:?} against {other:?}"));
        }
    }
    match lean.next() {
        Some(more) => Err(format!("the lean trace goes on with {more:?}")),
        None => Ok(()),
    }
}

/// Whether what a lean trace kept says of each message what its bytes say. It decodes the bytes
/// by itself, so a summary that leaves a message out, or gives it another range, is found.
fn says_the_same(bytes: &Payload, kept: &Payload) -> bool {
    let Some(summary) = kept.summary() else {
        return bytes == kept;
    };
    let messages = messages_of(bytes);
    bytes.wire_len() == summary.frame_len()
        && messages.len() == summary.said().count()
        && messages
            .iter()
            .zip(summary.said())
            .all(|((range, message), said)| {
                (*range, message.kind(), message.term()) == (said.range, kind_of(&said), said.term)
            })
}
