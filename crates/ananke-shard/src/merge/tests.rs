//! The way between the log's commands and the rules' entries.

use super::*;

/// One of each, with R's descriptor as `Merge` carries it.
fn entries() -> Vec<Entry> {
    let voters = vec![ServerId(1), ServerId(2), ServerId(5)];
    let into_start = Bytes::from_static(b"a");
    let state = RangeState::Subsumed {
        into: 7,
        into_start: into_start.clone(),
        begun: 40,
        index: 17,
    };
    let right = RangeDescriptor {
        range: RangeId(8),
        start: Bytes::from_static(b"k"),
        end: Bytes::from_static(b"z"),
        generation: 6,
        voters: voters.clone(),
        state,
    };
    vec![
        Entry::Begin(MergeBegin {
            right: 8,
            right_generation: 6,
            boundary: Bytes::from_static(b"k"),
            voters: voters.clone(),
        }),
        Entry::Subsume(Subsume {
            into: 7,
            into_start,
            begun: 40,
            right_generation: 6,
            voters,
        }),
        Entry::Merge(Merge {
            right,
            begun: 40,
            right_index: 17,
        }),
        Entry::Abort(MergeAbort {
            right: 8,
            begun: 40,
        }),
        Entry::Unfreeze(Unfreeze {
            from: 7,
            begun: 40,
            index: 17,
        }),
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
