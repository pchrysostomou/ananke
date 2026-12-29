//! The clause as its sentence reads, asked of a whole trace. The fold forgets as it goes; this looks up what the
//! trace says of one replica from the first record on. The two are compared with each other.
// D-287

use std::collections::BTreeMap;

use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, RecoveredAs, TraceEvent};

/// What one record says of a node's replica of a range.
struct Word {
    place: usize,
    at: Instant,
    decided: Instant,
    /// That there is one from here on, or that it has gone.
    there: bool,
}

/// All that `records` say of whether `node` has a replica of `range`.
fn words(records: &[TraceRecord], node: u64, range: u64) -> Vec<Word> {
    let mut words = Vec::new();
    let mut had = false;
    // Whether this start of the node has recovered it as one whose store was given up.
    let mut recovered = false;
    for (place, record) in records.iter().enumerate() {
        let here = record.node.is_some_and(|own| u64::from(own.get()) == node);
        recovered = match &record.event {
            TraceEvent::RaftRecovered {
                range: of, state, ..
            } if here && *of == range => !matches!(state, RecoveredAs::Neither),
            TraceEvent::NodeCrashed { node: of } if u64::from(of.get()) == node => false,
            TraceEvent::RaftRefused { server, .. } if *server == node => false,
            _ => recovered,
        };
        let there = match &record.event {
            TraceEvent::RangeCreated { range: of, .. }
            | TraceEvent::RaftRecovered { range: of, .. }
            | TraceEvent::RaftSnapshot {
                range: of,
                taken: false,
                ..
            } if here && *of == range => true,
            TraceEvent::RangeRemoved { range: of, .. } if here && *of == range => false,
            // A start speaks of the ranges it states, and of the ones that the node had before and that it did
            // not recover as given up.
            TraceEvent::RangesRestated { ranges, .. } if here => match ranges.contains(&range) {
                false if !had || recovered => continue,
                stated => stated,
            },
            TraceEvent::RaftRefused { server, .. } if *server == node && had => false,
            _ => continue,
        };
        had |= there;
        words.push(Word {
            place,
            at: record.at,
            decided: record.decided,
            there,
        });
    }
    words
}

/// The place of the first record that says that a node applied an entry or served a read of a range of which it
/// had no replica when that was decided. It had none if the last word on that before was that it has gone.
#[must_use]
pub fn served_plainly(records: &[TraceRecord]) -> Option<usize> {
    let mut said = BTreeMap::new();
    let without = |(place, record): (usize, &TraceRecord)| {
        let (TraceEvent::RaftApply { server, range, .. }
        | TraceEvent::RaftRead { server, range, .. }) = record.event
        else {
            return None;
        };
        let words = said
            .entry((server, range))
            .or_insert_with(|| words(records, server, range));
        let before = words.iter().take_while(|word| word.place < place);
        let last = before
            .filter(|word| match word.there {
                true => word.decided <= record.decided,
                false if record.at == record.decided => word.at <= record.decided,
                false => word.at < record.decided,
            })
            .last();
        last.is_some_and(|word| !word.there).then_some(place)
    };
    records.iter().enumerate().find_map(without)
}
