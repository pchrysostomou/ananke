//! What a trace keeps of a message that was sent: its bytes, or a summary of them (D-264).
//!
//! A trace is *whole* by default: it keeps the bytes of every message. A *lean* one is for
//! runs so long that those bytes do not fit into memory. This crate knows no message format,
//! so the scenario says how a frame is summed up ([`SimConfig::lean`](crate::sim::SimConfig)).
//! A reader that needs the bytes cannot pass over a lean trace: [`Payload::whole`] gives it an
//! error that says what is missing, and [`Payload::bytes`] panics with the same words.

use std::fmt;
use std::sync::Arc;

use bytes::Bytes;

/// What a trace keeps of a message that was sent.
#[derive(Clone, PartialEq, Eq)]
pub enum Payload {
    /// The bytes; `Bytes` is reference-counted.
    Whole(Bytes),
    /// A summary in their place.
    Lean(Summary),
}

impl Payload {
    /// The bytes, for a reader that cannot do without them.
    ///
    /// # Errors
    ///
    /// Where the trace is lean: `reader`, and what it has to do without.
    pub fn whole(&self, reader: &str) -> Result<&Bytes, String> {
        match self {
            Payload::Whole(bytes) => Ok(bytes),
            Payload::Lean(_) => Err(format!("{reader} {REFUSED}")),
        }
    }

    /// The bytes, for a reader that has no error to give.
    ///
    /// # Panics
    ///
    /// Where the trace is lean, in the words of [`whole`](Self::whole).
    #[must_use]
    #[track_caller]
    pub fn bytes(&self) -> &Bytes {
        match self.whole("this reader") {
            Ok(bytes) => bytes,
            Err(refused) => panic!("{refused}"),
        }
    }

    /// The summary of a lean trace, and `None` where the bytes are there.
    #[must_use]
    pub fn summary(&self) -> Option<&Summary> {
        match self {
            Payload::Whole(_) => None,
            Payload::Lean(summary) => Some(summary),
        }
    }

    /// The message's length on the wire, which both kinds of trace know.
    #[must_use]
    pub fn wire_len(&self) -> usize {
        match self {
            Payload::Whole(bytes) => bytes.len(),
            Payload::Lean(summary) => summary.frame_len(),
        }
    }

    /// The bytes of memory that this keeps, beside the event that holds it.
    #[must_use]
    pub fn kept(&self) -> usize {
        match self {
            Payload::Whole(bytes) => bytes.len(),
            Payload::Lean(summary) => summary.0.len(),
        }
    }
}

/// Why a reader refuses a lean trace.
pub const REFUSED: &str = "needs the bytes of each message, and this trace is lean: it keeps a \
     message's range, sender, kind, term and store number, and not its bytes (D-264)";

impl From<Bytes> for Payload {
    fn from(bytes: Bytes) -> Self {
        Payload::Whole(bytes)
    }
}

/// A whole one reads as its bytes always did.
impl fmt::Debug for Payload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Payload::Whole(bytes) => bytes.fmt(f),
            Payload::Lean(summary) => summary.fmt(f),
        }
    }
}

/// What a lean trace says of one message of a frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Said {
    /// The range it is about.
    pub range: u64,
    /// The server that the frame names as its sender.
    pub from: u64,
    /// Its kind, below 16: the scenario that sums up the frames numbers them.
    pub kind: u8,
    /// Its term.
    pub term: u64,
    /// Whether it resets the election timer of a server whose term is no higher.
    pub resets: bool,
    /// The number of the sender's store, in a message that names it.
    pub store: Option<u64>,
    /// An answer to a request of an earlier term, from which a leader takes nothing.
    pub stale: bool,
}

/// The summary of one frame: its length, the server that it names as the one it is for, and
/// each message in it. It is kept packed, a heartbeat in about 4 bytes and an answer with its
/// store's number in about 12, for a run of a thousand ranges sends millions of them.
#[derive(Clone, PartialEq, Eq)]
pub struct Summary(Arc<[u8]>);

const RESETS: u8 = 1 << 4;
const STALE: u8 = 1 << 5;
const STORE: u8 = 1 << 6;
/// The message has the sender of the one before it.
const SAME: u8 = 1 << 7;

impl Summary {
    /// The summary of a frame of `frame_len` bytes.
    ///
    /// # Panics
    ///
    /// If a kind is 16 or more.
    #[must_use]
    pub fn new(frame_len: usize, named: Option<u64>, said: &[Said]) -> Self {
        let mut packed = Vec::with_capacity(8 + 12 * said.len());
        number(&mut packed, frame_len as u64);
        // A server's number is one higher here, so that 0 can say that none is named.
        number(&mut packed, named.map_or(0, |server| server + 1));
        let mut before = None;
        for one in said {
            assert!(one.kind < 16, "kind {} has no room in a summary", one.kind);
            let same = before == Some(one.from);
            let flags = [(one.resets, RESETS), (one.stale, STALE), (same, SAME)];
            let flags = flags.iter().filter(|(on, _)| *on).map(|(_, bit)| bit);
            let store = if one.store.is_some() { STORE } else { 0 };
            packed.push(flags.fold(one.kind | store, |head, bit| head | bit));
            if !same {
                number(&mut packed, one.from);
            }
            number(&mut packed, one.range);
            number(&mut packed, one.term);
            // A store's number is drawn at random, so packing it like the others gains nothing.
            packed.extend(one.store.into_iter().flat_map(u64::to_le_bytes));
            before = Some(one.from);
        }
        Self(packed.into())
    }

    /// The frame's length on the wire.
    #[must_use]
    pub fn frame_len(&self) -> usize {
        usize::try_from(take(&mut &*self.0)).unwrap_or(usize::MAX)
    }

    /// The server that the frame names as the one it is for, if it names one.
    #[must_use]
    pub fn named(&self) -> Option<u64> {
        let mut rest = &*self.0;
        take(&mut rest);
        take(&mut rest).checked_sub(1)
    }

    /// Every message of the frame, in its order.
    pub fn said(&self) -> impl Iterator<Item = Said> + '_ {
        let mut rest = &*self.0;
        take(&mut rest);
        take(&mut rest);
        let mut from = 0;
        std::iter::from_fn(move || {
            let (&head, after) = rest.split_first()?;
            rest = after;
            if head & SAME == 0 {
                from = take(&mut rest);
            }
            let (range, term) = (take(&mut rest), take(&mut rest));
            let store = (head & STORE != 0).then(|| {
                let (store, after) = rest.split_first_chunk().expect("a store's number");
                rest = after;
                u64::from_le_bytes(*store)
            });
            Some(Said {
                range,
                from,
                kind: head & 0x0f,
                term,
                resets: head & RESETS != 0,
                store,
                stale: head & STALE != 0,
            })
        })
    }
}

impl fmt::Debug for Summary {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Summary")
            .field("frame_len", &self.frame_len())
            .field("named", &self.named())
            .field("said", &self.said().collect::<Vec<_>>())
            .finish()
    }
}

/// Seven bits a byte, the lowest first; the top bit says that more follow.
fn number(packed: &mut Vec<u8>, mut number: u64) {
    while number >= 0x80 {
        packed.push(number as u8 | 0x80);
        number >>= 7;
    }
    packed.push(number as u8);
}

fn take(rest: &mut &[u8]) -> u64 {
    let mut number = 0;
    for shift in (0..).step_by(7) {
        let (&byte, after) = rest.split_first().expect("a number in a summary");
        *rest = after;
        number |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            break;
        }
    }
    number
}

#[cfg(test)]
mod tests {
    use super::*;

    fn heartbeat(range: u64, term: u64) -> Said {
        Said {
            range,
            from: 3,
            kind: 5,
            term,
            resets: true,
            store: None,
            stale: false,
        }
    }

    #[test]
    fn a_summary_says_what_it_was_given() {
        let answer = Said {
            store: Some(u64::MAX - 7),
            resets: false,
            stale: true,
            kind: 15,
            ..heartbeat(u64::MAX, u64::MAX)
        };
        let of_another = Said {
            from: 0,
            ..heartbeat(0, 0)
        };
        let said = [heartbeat(127, 128), answer, of_another, heartbeat(1, 1)];
        for (frame_len, named) in [(0, None), (300, Some(0)), (1 << 24, Some(4))] {
            let summary = Summary::new(frame_len, named, &said);
            assert_eq!(summary.frame_len(), frame_len);
            assert_eq!(summary.named(), named);
            assert_eq!(summary.said().collect::<Vec<_>>(), said);
            // One message less, or one that says anything else, is another summary.
            assert_ne!(summary, Summary::new(frame_len, named, &said[..3]));
        }
        assert_eq!(Summary::new(9, None, &[]).said().count(), 0);
    }

    /// The size is what a lean trace is for. The first message of a frame names its sender.
    #[test]
    fn a_heartbeat_takes_four_bytes_and_an_answer_twelve() {
        let kept = |said: &[Said]| Payload::Lean(Summary::new(100, None, said)).kept();
        let answer = Said {
            store: Some(u64::MAX),
            ..heartbeat(1000, 9)
        };
        let none = kept(&[]);
        assert_eq!(kept(&[heartbeat(1000, 9)]) - none, 5);
        assert_eq!(
            kept(&[heartbeat(1000, 9); 11]) - kept(&[heartbeat(1000, 9)]),
            40
        );
        assert_eq!(kept(&[answer; 11]) - kept(&[answer]), 120);
    }

    #[test]
    fn a_reader_of_bytes_refuses_a_summary_and_says_what_is_missing() {
        let whole = Payload::from(Bytes::from_static(b"hi"));
        assert_eq!(whole.whole("a check").unwrap(), &b"hi"[..]);
        assert_eq!(whole.bytes(), &b"hi"[..]);
        assert_eq!(format!("{whole:?}"), "b\"hi\"");
        assert_eq!((whole.wire_len(), whole.kept()), (2, 2));

        let lean = Payload::Lean(Summary::new(70, None, &[heartbeat(4, 2)]));
        let refused = lean.whole("a check").unwrap_err();
        assert!(refused.starts_with("a check needs the bytes of each message"));
        assert!(refused.contains("this trace is lean"), "{refused}");
        let asked = std::panic::catch_unwind(|| lean.bytes().len()).unwrap_err();
        let said = asked.downcast_ref::<String>().expect("words");
        assert!(said.contains("needs the bytes of each message"), "{said}");
        assert_eq!(lean.wire_len(), 70);
        // The room for a summary is not paid for by the events of a whole trace.
        assert_eq!(size_of::<Payload>(), size_of::<Bytes>());
    }
}
