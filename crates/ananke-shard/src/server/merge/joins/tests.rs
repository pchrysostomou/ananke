//! What a server that joins is asked, and what comes of its answers.
// D-NNN

use ananke_env::RangeState;
use ananke_raft::client::Response;
use bytes::Bytes;

use super::*;

const L: RangeId = RangeId(12);
const NEW: ServerId = ServerId(4);
const CHANGE: (Term, Index) = (3, 40);
const EVERY: Duration = Duration::from_millis(20);

/// L's descriptor on a replica whose last merge gave the range the generation `since`.
fn held(since: u64) -> RangeDescriptor {
    RangeDescriptor {
        range: L,
        start: Bytes::from_static(b"a"),
        end: Bytes::from_static(b"m"),
        generation: 9,
        voters: vec![ServerId(1), ServerId(2), ServerId(3)],
        state: RangeState::Live,
        since,
    }
}

fn answer(seq: u64, value: Option<Bytes>) -> RangedResponse {
    let reply = Reply::Outcome(Outcome::Value(value));
    let client = 0;
    RangedResponse {
        range: L,
        response: Response { client, seq, reply },
    }
}

/// One question to a server goes out at once and again after each interval, under one number until
/// it is answered. The answer counts from that server alone. It says which merge the server's
/// replica has applied last, and none where the server has no replica. The question ends with its
/// change.
// D-NNN
#[test]
fn a_server_that_joins_is_asked_until_its_replica_answers() {
    let start = Instant::from_nanos(1_000_000_000);
    let mut joins = Joins::default();
    joins.0.insert((L, NEW), Join::of(CHANGE));
    let mut seq = 7;
    let ask = |number| vec![(NEW, L, number, Command::ProbeReplica)];
    assert_eq!(joins.sends(&mut seq, start, EVERY), ask(8));
    assert_eq!(joins.sends(&mut seq, start, EVERY), [], "it is under way");
    assert_eq!(joins.due(), Some(start + EVERY));
    assert_eq!(joins.sends(&mut seq, start + EVERY, EVERY), ask(8));

    let said = |joins: &Joins| joins.0[&(L, NEW)].said;
    let from_new = |server| server == NEW;
    let value = |since| Some(held(since).encode());
    assert!(!joins.heard(&answer(9, value(5)), from_new), "no question");
    assert!(joins.heard(&answer(8, value(5)), |_| false));
    assert_eq!(said(&joins), None, "another server's");
    assert!(joins.heard(&answer(8, value(5)), from_new));
    assert_eq!(said(&joins), Some(5));
    // The next question is a new one.
    assert_eq!(joins.sends(&mut seq, start + EVERY * 2, EVERY), ask(9));
    assert!(joins.heard(&answer(9, None), from_new));
    assert_eq!(said(&joins), Some(0));

    joins.keep(|range| (range == L).then_some(CHANGE));
    assert!(!joins.is_empty());
    joins.keep(|_| Some((CHANGE.0 + 1, CHANGE.1)));
    assert!(joins.is_empty());
}
