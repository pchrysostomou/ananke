//! What a server that joins is asked, and what comes of its answers.
// D-276

use ananke_env::RangeState;
use ananke_raft::client::Response;
use ananke_raft::core::{RaftConfig, Role};
use ananke_raft::{Configuration, Input, Message};
use bytes::Bytes;

use super::*;
use crate::range_variant::RangeVariant;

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
// D-276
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

/// The generation that the last merge gave L, where one did.
const MERGED: u64 = 5;

/// What the `raft` task asks before each step, on a node whose L was last merged at `since`.
fn lookup(since: u64, variants: RangeVariants) -> JoinLookup {
    let merges = Merges::new(([10, 0, 0, 1], 1).into(), None, None);
    let table = BTreeMap::from([(L, held(since))]);
    JoinLookup::new(merges, Arc::new(Mutex::new(table)), variants)
}

/// Server 1's core of L, whose only voter it is.
fn alone() -> Raft {
    let voters = Configuration::of(&[ServerId(1)]);
    let config = RaftConfig::default();
    Raft::restore(ServerId(1), voters, config, 7, CHANGE.0, None, Vec::new())
}

/// `core` leads in a term of its own and takes the change that adds `new`.
fn adds(core: &mut Raft, new: ServerId) -> (Term, Index) {
    let mut ticks = 0..200;
    while core.role() != Role::Leader {
        ticks.next().expect("a lone voter leads soon");
        core.step(Input::Tick);
    }
    core.step(Input::Applied(core.commit()));
    core.step(Input::Change(vec![ServerId(1), new]));
    core.change_id().expect("the change is under way")
}

/// Another server leads in the next term, and the change of `core` is over.
fn is_deposed(core: &mut Raft) {
    let message = Message::AppendEntries {
        term: core.term() + 1,
        prev_index: 0,
        prev_term: 0,
        entries: Vec::new(),
        commit: 0,
        sent: 0,
        settled: false,
    };
    let (from, now) = (ServerId(9), 0);
    core.step(Input::Message { from, message, now });
    assert_eq!(core.change_id(), None);
}

/// Whom the node asks `number` seconds after its start. The first question there gets that number.
fn asked(lookup: &JoinLookup, number: u64) -> Vec<(ServerId, u64)> {
    let now = Instant::from_nanos(number * 1_000_000_000);
    let mut state = lookup.merges.state();
    let sends = state.joins.sends(&mut (number - 1), now, EVERY);
    let named = |(server, _, number, _)| (server, number);
    sends.into_iter().map(named).collect()
}

/// A change in a range that never merged waits for no word of a merge, and nobody is asked for one.
/// In a range that has merged the change waits, and the new server is asked. Under the variant it
/// does neither.
// D-276: a server that joins a range has applied its last merge.
#[test]
fn a_change_waits_for_a_merge_only_in_a_range_that_has_merged() {
    let without = RangeVariants::of(&[RangeVariant::JoinWithoutTheMerge]);
    let correct = RangeVariants::correct();
    for (since, variants, waits) in [
        (0, correct, false),
        (MERGED, correct, true),
        (MERGED, without, false),
    ] {
        let (lookup, mut core) = (lookup(since, variants), alone());
        adds(&mut core, NEW);
        lookup.tell(L, &mut core);
        let wanted: Vec<ServerId> = core.merges_wanted().collect();
        let whom = if waits { vec![NEW] } else { Vec::new() };
        assert_eq!(wanted, whom, "the core: {since}, {waits}");
        let whom: Vec<_> = whom.into_iter().map(|server| (server, 1)).collect();
        assert_eq!(asked(&lookup, 1), whom, "the node: {since}, {waits}");
    }
}

/// The new server's answer ends the wait once it names the last merge, and not before. It counts for
/// the change that asked: an answer from before the leader's present term, which comes only now, is
/// nobody's, and one that had come and was not told yet is dropped. So is the answer of a server that
/// joins no more, since the change under way adds another.
// D-276: a server that joins a range has applied its last merge.
#[test]
fn an_answer_counts_for_the_change_that_asked() {
    let (lookup, mut core) = (lookup(MERGED, RangeVariants::correct()), alone());
    let other = ServerId(5);
    let told = |core: &mut Raft| {
        lookup.tell(L, core);
        core.merges_wanted().collect::<Vec<_>>()
    };
    let hears = |from: ServerId, number, since| {
        let value = Some(held(since).encode());
        let mut state = lookup.merges.state();
        state
            .joins
            .heard(&answer(number, value), |server| server == from)
    };

    adds(&mut core, NEW);
    assert_eq!(told(&mut core), [NEW]);
    assert_eq!(asked(&lookup, 1), [(NEW, 1)]);
    assert!(hears(NEW, 1, MERGED - 1));
    assert_eq!(told(&mut core), [NEW], "it has not come to the merge");

    // The answer that names the merge is there, and the leader is deposed before its core hears it.
    assert_eq!(asked(&lookup, 2), [(NEW, 2)]);
    assert!(hears(NEW, 2, MERGED));
    is_deposed(&mut core);
    let again = adds(&mut core, NEW);
    assert_eq!(
        told(&mut core),
        [NEW],
        "an answer to an earlier term's change"
    );
    assert_eq!(asked(&lookup, 3), [(NEW, 3)]);
    assert!(!hears(NEW, 2, MERGED), "nobody waits for it");
    assert!(hears(NEW, 3, MERGED));
    assert_eq!(told(&mut core), [], "its own change's");
    assert_eq!(core.change_id(), Some(again));

    // The next change adds another server.
    is_deposed(&mut core);
    adds(&mut core, NEW);
    assert_eq!(told(&mut core), [NEW]);
    assert_eq!(asked(&lookup, 4), [(NEW, 4)]);
    is_deposed(&mut core);
    let last = adds(&mut core, other);
    assert_eq!(told(&mut core), [other]);
    lookup.merges.state().joins.keep(|_| Some(last));
    assert!(!hears(NEW, 4, MERGED), "it joins no more");
    assert_eq!(told(&mut core), [other]);
}
