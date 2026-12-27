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
/// whatever else does not decode to the last message, keeps its bytes. So does a frame with the
/// final chunk of a snapshot: the pre-vote checks read there which snapshot a server was given
/// ([`crate::raft::Report::install_stream_terms`]), and there is one such chunk for an install.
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
    if frames
        .iter()
        .any(|(_, frame)| ends_a_snapshot(&frame.message))
    {
        return whole();
    }
    let said = frames.iter().map(|(range, frame)| said_of(*range, frame));
    let Some(said) = said.collect::<Option<Vec<_>>>() else {
        return whole();
    };
    Payload::Lean(Summary::new(frame.len(), named, &said))
}

fn ends_a_snapshot(message: &Message) -> bool {
    matches!(message, Message::InstallSnapshot { done: true, .. })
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
        let differs = match (&one.event, &other.event) {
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
            ) if (one.at, one.decided, one.node, id, from, to)
                == (other.at, other.decided, other.node, i, f, t) =>
            {
                summary_differs(payload, kept)
            }
            _ => (one != other).then(|| "another record".to_owned()),
        };
        if let Some(differs) = differs {
            return Err(format!(
                "record {index} differs, {differs}: {one:?} against {other:?}"
            ));
        }
    }
    match lean.next() {
        Some(more) => Err(format!("the lean trace goes on with {more:?}")),
        None => Ok(()),
    }
}

/// What a lean trace kept of a frame that its bytes do not say, in words. The bytes are read here
/// by themselves and not through [`said_of`], so that a summary which leaves a message out, or says
/// anything else of one, is found.
fn summary_differs(bytes: &Payload, kept: &Payload) -> Option<String> {
    let messages = messages_of(bytes);
    let sent = messages.len();
    let ends = messages.iter().any(|(_, one)| ends_a_snapshot(one));
    let Some(summary) = kept.summary() else {
        if bytes != kept {
            return Some("other bytes".to_owned());
        }
        return (sent > 0 && !ends).then(|| format!("it keeps the bytes of {sent} messages"));
    };
    if ends {
        return Some("the final chunk of a snapshot is only summed up".to_owned());
    }
    let (len, bytes_len) = (summary.frame_len(), bytes.wire_len());
    if len != bytes_len {
        return Some(format!("a length of {len} for {bytes_len}"));
    }
    let (named, senders) = named_and_senders(bytes.bytes());
    if named != summary.named() {
        let kept = summary.named();
        return Some(format!("it names {kept:?} as its receiver for {named:?}"));
    }
    let count = summary.said().count();
    if (sent, senders.len()) != (count, count) {
        return Some(format!("a summary of {count} messages for {sent}"));
    }
    for (place, said) in summary.said().enumerate() {
        let ((range, message), sender) = (&messages[place], senders[place]);
        let store = match message {
            Message::AppendEntriesResponse { incarnation, .. }
            | Message::InstallSnapshotResponse {
                incarnation,
                status: SnapshotStatus::Installed,
                ..
            } => Some(*incarnation),
            _ => None,
        };
        let resets = ["append-entries", "install-snapshot"].contains(&message.kind());
        let parts = [
            ("range", said.range == *range),
            ("sender", said.from == sender),
            ("kind", kind_of(&said) == message.kind()),
            ("term", said.term == message.term()),
            ("store", said.store == store),
            ("rule for a timer", said.resets == resets),
            ("staleness", said.stale == message.answers_an_earlier_term()),
        ];
        if let Some((part, _)) = parts.iter().find(|(_, same)| !same) {
            return Some(format!(
                "message {place} has another {part}: {said:?} for {message:?}"
            ));
        }
    }
    None
}

/// The server that a frame names as the one it is for, and the sender of each of its messages.
fn named_and_senders(frame: &Bytes) -> (Option<u64>, Vec<u64>) {
    if let Ok(one) = Frame::decode(frame.clone()) {
        return (None, vec![one.from.0]);
    }
    let Ok(batch) = ananke_shard::decode(frame) else {
        return (None, Vec::new());
    };
    let senders = batch.messages.iter().map(|tagged| tagged.frame.from.0);
    (batch.to.map(|server| server.0), senders.collect())
}
