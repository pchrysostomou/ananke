//! A run with a lean trace (D-264): what the simulator keeps of a frame in the place of its
//! bytes, how a scenario is run so, and what the checks read out of either kind of trace.
//!
//! Three readers take a lean trace: the timer check, check 13 ([`crate::answers`]) and the
//! rule on the stores' numbers ([`crate::resets`]). Everything else that reads a message
//! refuses one ([`ananke_env::REFUSED`]).

use std::cell::Cell;

use ananke_env::sim::{RunHeader, Sim, TraceRecord};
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

/// `records` as a lean trace has them, for a run that a test writes by hand.
#[cfg(test)]
pub(crate) fn summed_up(records: &[TraceRecord]) -> Vec<TraceRecord> {
    let mut records = records.to_vec();
    for record in &mut records {
        if let TraceEvent::MessageSent { payload, .. } = &mut record.event {
            *payload = sum_up(payload.bytes());
        }
    }
    records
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

/// Refuses a lean run, for what counts records or looks a number of them back. A lean trace has
/// no polls, so the same number of records is a longer time in it, and `reader` would see
/// another part of the run than it sees in a whole trace.
///
/// # Panics
///
/// Where the run's trace is lean.
#[track_caller]
pub(crate) fn refuse(run: &RunHeader, reader: &str) {
    assert!(!run.is_lean(), "{reader} {COUNTS}");
}

const COUNTS: &str = "counts the records of a trace, and this trace is lean: it has no polls, so \
     the same number of records is a longer time in it (D-264)";

/// Why a run is stopped at `cap` records, once it has more. The cap is for a whole trace, so the
/// polls that a lean one leaves out are counted with it: a lean run is refused at the moment at
/// which the same run with a whole trace is stopped as a runaway, and not later or never.
pub(crate) fn over_the_cap(sim: &Sim, cap: usize) -> Option<String> {
    let (len, now) = (sim.whole_trace_len(), sim.now());
    if len <= cap {
        return None;
    }
    let runaway = format!("runaway: {len} trace records by {now:?}, over the cap of {cap}");
    if !sim.run_header().is_lean() {
        return Some(runaway);
    }
    let held = sim.trace_len();
    Some(format!(
        "refused: the cap of {cap} records {COUNTS}. This one holds {held}, and with its polls \
         {len} by {now:?}. A lean run needs a bound of its own"
    ))
}

/// The bytes that the trace of one large run may take: four such runs at once have room on a machine with
/// 16 GB.
pub const MOST_BYTES: usize = 2_000_000_000;

/// What a large run may take before it is stopped. `TRACE_CAP` is for the whole traces of a sweep, and a
/// right run with a thousand ranges passes it before it has come to rest. So a large run has two caps, and
/// each has words of its own.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Caps {
    /// Records, with the polls that a lean trace leaves out. The scenario sets it to twice what a right run
    /// of its own has. A run that gets there has gone astray.
    pub records: usize,
    /// Bytes of the trace ([`Sim::trace_bytes`]). A run that gets there may be right, and is too large for
    /// the machine.
    pub bytes: usize,
}

/// Why a large run is stopped, once it has more than one of its `caps` allows.
pub(crate) fn over_the_caps(sim: &Sim, caps: Caps) -> Option<String> {
    let (records, bytes, now) = (sim.whole_trace_len(), sim.trace_bytes(), sim.now());
    if records > caps.records {
        return Some(format!(
            "runaway: {records} trace records by {now:?}, polls counted, over the {} that are twice a right \
             run of this scenario",
            caps.records
        ));
    }
    (bytes > caps.bytes).then(|| {
        format!(
            "too large for this machine: the trace takes {bytes} bytes by {now:?}, over the {} that one run \
             may take",
            caps.bytes
        )
    })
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
/// anything else of one, is found. Shared with [`sum_up`] are the decoders, [`ends_a_snapshot`] and
/// [`Message::answers_an_earlier_term`]: a mistake in one of these is in both.
fn summary_differs(bytes: &Payload, kept: &Payload) -> Option<String> {
    let messages = messages_of(bytes);
    let sent = messages.len();
    let ends = messages.iter().any(|(_, one)| ends_a_snapshot(one));
    let (named, senders, malformed) = read_frame(bytes.bytes());
    let Some(summary) = kept.summary() else {
        if bytes != kept {
            return Some("other bytes".to_owned());
        }
        // Nothing can be said of a message that does not decode, so its frame keeps its bytes.
        let has_a_summary = sent > 0 && !ends && malformed == 0;
        return has_a_summary.then(|| format!("it keeps the bytes of {sent} messages"));
    };
    if malformed > 0 {
        return Some(format!(
            "a summary leaves out {malformed} of its messages, which do not decode"
        ));
    }
    if ends {
        return Some("the final chunk of a snapshot is only summed up".to_owned());
    }
    let (len, bytes_len) = (summary.frame_len(), bytes.wire_len());
    if len != bytes_len {
        return Some(format!("a length of {len} for {bytes_len}"));
    }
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

/// The server that a frame names as the one it is for, the sender of each message that decodes,
/// and how many messages do not.
fn read_frame(frame: &Bytes) -> (Option<u64>, Vec<u64>, usize) {
    if let Ok(one) = Frame::decode(frame.clone()) {
        return (None, vec![one.from.0], 0);
    }
    let Ok(batch) = ananke_shard::decode(frame) else {
        return (None, Vec::new(), 0);
    };
    let senders = batch.messages.iter().map(|tagged| tagged.frame.from.0);
    let named = batch.to.map(|server| server.0);
    (named, senders.collect(), batch.malformed)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use ananke_env::sim::SimConfig;
    use ananke_env::{Clock, Environment, Instant, MessageId, Network, Socket};
    use ananke_raft::types::ServerId;
    use ananke_shard::frame::{VERSION, VERSION_FOR_ONE};

    use super::*;
    use crate::raft::server_addr;

    /// When a run of one ticking task went over `cap` records, how many its trace held then, and
    /// what was said of it.
    fn stopped(lean: Option<fn(&Bytes) -> Payload>, cap: usize) -> (Instant, usize, String) {
        let mut config = SimConfig::new(7);
        config.lean = lean;
        let mut sim = Sim::new(config);
        let node = sim.add_node();
        let env = sim.env(node);
        env.clone().spawn("ticks", async move {
            loop {
                env.clock().sleep(Duration::from_millis(1)).await;
            }
        });
        for _ in 0..1_000 {
            sim.run_for(Duration::from_millis(5));
            if let Some(why) = over_the_cap(&sim, cap) {
                return (sim.now(), sim.trace_len(), why);
            }
        }
        panic!("five seconds of ticks stayed under {cap} records");
    }

    /// A large run is stopped by whichever of its two caps it passes first, and the words say which. A lean
    /// run and a whole one pass the records' cap at one moment. The bytes are those that the records and the
    /// messages keep.
    #[test]
    fn a_large_run_is_stopped_by_its_records_or_by_its_bytes() {
        let run = |lean: Option<fn(&Bytes) -> Payload>, caps: Caps| {
            let mut config = SimConfig::new(7);
            config.lean = lean;
            let mut sim = Sim::new(config);
            let (from, to) = (sim.add_node(), sim.add_node());
            let env = sim.env(from);
            env.clone().spawn("sends", async move {
                let socket = env.net().bind(server_addr(1)).await.expect("a socket");
                loop {
                    let _ = socket
                        .send(server_addr(2), Bytes::from_static(&[7; 500]))
                        .await;
                    env.clock().sleep(Duration::from_millis(1)).await;
                }
            });
            let _ = to;
            for _ in 0..1_000 {
                sim.run_for(Duration::from_millis(5));
                if let Some(why) = over_the_caps(&sim, caps) {
                    let kept = |one: &TraceRecord| match &one.event {
                        TraceEvent::MessageSent { payload, .. } => payload.kept(),
                        _ => 0,
                    };
                    let walked: usize = sim.trace().iter().map(kept).sum();
                    let own = sim.trace_len() * size_of::<TraceRecord>();
                    assert_eq!(sim.trace_bytes(), own + walked);
                    return (sim.now(), why);
                }
            }
            panic!("five seconds of messages stayed under {caps:?}");
        };
        let (records, bytes) = (400, 60_000);
        let few = Caps {
            records,
            bytes: usize::MAX,
        };
        let (at, why) = run(None, few);
        assert!(
            why.starts_with("runaway: ") && why.contains("over the 400 "),
            "{why}"
        );
        assert_eq!(run(Some(sum_up), few).0, at);
        let small = Caps {
            records: usize::MAX,
            bytes,
        };
        let (at_bytes, why) = run(None, small);
        assert!(why.starts_with("too large for this machine: "), "{why}");
        assert!(why.contains("over the 60000 "), "{why}");
        let both = Caps { records, bytes };
        assert_eq!(run(None, both).0, at.min(at_bytes));
    }

    /// The polls of a run count for its cap. A lean trace has none of them, so by itself it stays
    /// under the cap here, and it is refused at the same moment all the same.
    #[test]
    fn a_lean_run_is_refused_where_a_whole_one_is_a_runaway() {
        const CAP: usize = 200;
        let (at, held, runaway) = stopped(None, CAP);
        assert!(held > CAP, "{held}");
        let said = format!("runaway: {held} trace records by {at:?}, over the cap of {CAP}");
        assert_eq!(runaway, said);

        let (lean_at, lean_held, refused) = stopped(Some(sum_up), CAP);
        assert_eq!(lean_at, at, "{refused}");
        assert!(lean_held < CAP, "{lean_held} records without the polls");
        assert!(
            refused.starts_with(&format!("refused: the cap of {CAP} records {COUNTS}. ")),
            "{refused}"
        );
        assert!(
            refused.contains(&format!("with its polls {held} by {at:?}. ")),
            "{refused}"
        );
    }

    /// The number of the store that [`answer`] names.
    const STORE: u64 = 0xdead_beef_0000_0001;

    fn message(from: u64, message: Message) -> Bytes {
        let from = ServerId(from);
        Frame { from, message }.encode()
    }

    fn heartbeat() -> Message {
        Message::AppendEntries {
            term: 5,
            prev_index: 4,
            prev_term: 1,
            entries: Vec::new(),
            commit: 4,
            sent: 9,
            settled: false,
        }
    }

    /// An answer that refuses an append. With a `hint` of 0 the append was of an earlier term.
    fn answer(hint: u64) -> Message {
        Message::AppendEntriesResponse {
            term: 6,
            success: false,
            prev_index: 4,
            match_index: 0,
            hint,
            echo: 1,
            local: 2,
            incarnation: STORE,
            refused: false,
            reseeded: false,
        }
    }

    fn chunk(done: bool) -> Message {
        Message::InstallSnapshot {
            term: 3,
            last_index: 7,
            last_term: 2,
            take: 1,
            open: Bytes::new(),
            file: Bytes::from_static(b"data"),
            offset: 0,
            total: 3,
            done,
            data: Bytes::from_static(b"abc"),
        }
    }

    /// A node's frame, byte by byte: whom it is for, if it says so, and each message behind its
    /// range. No run of a sweep had one with two senders, or with a message that does not decode.
    fn batch(to: Option<u64>, messages: &[(u64, Bytes)]) -> Bytes {
        let mut out = vec![to.map_or(VERSION, |_| VERSION_FOR_ONE)];
        out.extend(to.into_iter().flat_map(u64::to_le_bytes));
        out.extend(u32::try_from(messages.len()).expect("few").to_le_bytes());
        for (range, message) in messages {
            out.extend(range.to_le_bytes());
            out.extend(u32::try_from(message.len()).expect("short").to_le_bytes());
            out.extend(message);
        }
        out.into()
    }

    /// What [`same_run`] says of a run that sent `frame`, of which its lean trace has `kept`.
    fn told(frame: &Bytes, kept: &Payload) -> Result<(), String> {
        let sent = |payload: &Payload| {
            let (at, id, payload) = (Instant::ZERO, MessageId::new(1), payload.clone());
            let (from, to) = (server_addr(3), server_addr(2));
            [TraceRecord {
                at,
                decided: at,
                node: None,
                event: TraceEvent::MessageSent {
                    id,
                    from,
                    to,
                    payload,
                },
            }]
        };
        same_run(&sent(&frame.clone().into()), &sent(kept))
    }

    /// A summary of the other messages would leave out in silence the one that does not decode.
    #[test]
    fn a_frame_with_a_message_that_does_not_decode_keeps_its_bytes() {
        let beside = (1, message(3, heartbeat()));
        let frame = batch(None, &[beside.clone(), (2, vec![0xff; 20].into())]);
        let decoded = ananke_shard::decode(&frame).expect("the framing is sound");
        assert_eq!((decoded.messages.len(), decoded.malformed), (1, 1));
        let kept = sum_up(&frame);
        assert_eq!(kept, Payload::Whole(frame.clone()), "summed up");
        assert_eq!(told(&frame, &kept), Ok(()));
        // And a lean trace that has the summary of the heartbeat alone is told from the whole one.
        let alone = sum_up(&batch(None, &[beside]));
        let said = alone.summary().expect("a heartbeat decodes").said();
        let short = Summary::new(frame.len(), None, &said.collect::<Vec<_>>());
        let why = told(&frame, &Payload::Lean(short)).expect_err("a message is left out");
        let words = "record 0 differs, a summary leaves out 1 of its messages, which do not decode";
        assert!(why.starts_with(words), "{why}");
    }

    /// The pre-vote checks read the final chunk, so its frame keeps its bytes, wherever the chunk
    /// stands in it. [`same_run`] knows such a chunk by the rule of [`sum_up`]: where that rule is
    /// wrong, both are, and only this test sees it.
    #[test]
    fn a_frame_with_the_final_chunk_of_a_snapshot_keeps_its_bytes() {
        let last = message(3, chunk(true));
        let (one, two) = ((1, message(3, heartbeat())), (2, last.clone()));
        for frame in [
            last,
            batch(None, std::slice::from_ref(&two)),
            batch(None, &[one.clone(), two.clone()]),
            batch(Some(2), &[two, one]),
        ] {
            let kept = sum_up(&frame);
            assert_eq!(kept, Payload::Whole(frame.clone()), "summed up");
            assert_eq!(told(&frame, &kept), Ok(()));
        }
        let earlier = sum_up(&batch(None, &[(2, message(3, chunk(false)))]));
        assert!(earlier.summary().is_some(), "{earlier:?}");
    }

    /// A frame for one server, with messages of two. What its summary has to say is written out.
    #[test]
    fn a_summary_names_the_receiver_and_the_sender_of_each_message() {
        let messages = [
            (1, message(3, heartbeat())),
            (u64::MAX, message(4, answer(1))),
            (9, message(4, answer(0))),
            (12, message(3, chunk(false))),
        ];
        let frame = batch(Some(2), &messages);
        let kept = sum_up(&frame);
        let summary = kept.summary().expect("every message decodes");
        assert_eq!(summary.frame_len(), frame.len());
        assert_eq!(summary.named(), Some(2));
        let of = |range, from, kind, term| Said {
            range,
            from,
            kind,
            term,
            resets: false,
            store: None,
            stale: false,
        };
        let (heartbeat, chunk) = (of(1, 3, 4, 5), of(12, 3, 7, 3));
        let (refusal, late) = (of(u64::MAX, 4, 5, 6), of(9, 4, 5, 6));
        let store = Some(STORE);
        let expected = [
            Said {
                resets: true,
                ..heartbeat
            },
            Said { store, ..refusal },
            Said {
                store,
                stale: true,
                ..late
            },
            Said {
                resets: true,
                ..chunk
            },
        ];
        assert_eq!(summary.said().collect::<Vec<_>>(), expected);
        assert_eq!(told(&frame, &kept), Ok(()));
    }
}
