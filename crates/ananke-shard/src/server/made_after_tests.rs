//! Which range a node whose engine a re-seed built takes for one that was made after its loss ([`crate::made_after`]).
//!
//! Server 1 is the node. It holds [`X`], whose span has all the keys of [`R`]. Server 2 asks it for its vote in R, or an
//! install takes the keys from X and another one brings R. The courses of the simulator show the same with three nodes.
//! What they bring about on few seeds or on none is asked here of the node by itself.
// D-326

use ananke_env::sim::SimEnv;
use ananke_raft::store::PURPOSE_META;

use super::collection_tests::{X, described, server_one, snapshot_task};
use super::promise_tests::{R, TERM, asked, right};
use super::*;
use crate::install::tests::{
    TAKE, checkpoint_of, completed, finished_with, on_a_node, placeholder_streamed,
};
use crate::system::{META_RANGE, MetaRecord, meta_record_key};

/// What server 1 has of X, and what is said of R.
#[derive(Clone, Copy, Debug)]
struct Held {
    /// The generation of X.
    generation: u64,
    /// Where the log of X ended as its word came, if it has it.
    told_at: Option<Index>,
    /// How far X has applied its log.
    applied: Index,
    /// The generation of R, and since which one it has keys that a merge gave it. An install brings them, and the
    /// node's replica of the meta range has them.
    right: (u64, u64),
}

/// X got its word as its log ended at 6, and has applied that. R was split off behind it.
const SHOWN: Held = Held {
    generation: 3,
    told_at: Some(6),
    applied: 6,
    right: (4, 0),
};

impl Held {
    fn right(self) -> RangeDescriptor {
        let (generation, since) = self.right;
        RangeDescriptor {
            generation,
            since,
            ..right()
        }
    }
}

/// Server 1 as `held` has it, a node with `bug` that lost its engine once. The meta range was told of R if it `knows`.
async fn rebuilt(
    env: &SimEnv,
    held: Held,
    knows: bool,
    bug: Option<RangeVariant>,
) -> ServerHost<SimEnv> {
    let x = described(held.generation, &[1, 2, 3]);
    let (mut host, _) = server_one(env, &x, &Queue::new()).await;
    host.on_a_reseed = true;
    host.raft.names_stores = true;
    host.raft.rebuilt_stores_vote = true;
    host.range_variants = RangeVariants::of(bug.as_slice());
    let disk = lock(&host.stores)[&X].clone();
    let mut writes = WriteBatch::new();
    let word = held
        .told_at
        .map(|told_at| [&[3], &told_at.to_le_bytes()[..]].concat());
    let mark = Bytes::from(word.unwrap_or_else(|| vec![1]));
    writes.put(disk.prefix().key(PURPOSE_META, b"reseeded"), mark);
    if knows {
        let of = held.right();
        let record = MetaRecord {
            start: of.start,
            range: R,
            generation: of.generation,
            voters: of.voters,
            since: of.since,
        };
        writes.put(meta_record_key(&of.end), record.encode());
    }
    disk.apply(2, writes).await.expect("an apply");
    for range in [X, META_RANGE] {
        let store = disk.open_sibling(KeyPrefix::group(range.get())).await;
        let (store, _) = store.expect("the store of a range");
        lock(&host.stores).insert(range, Arc::new(store));
    }
    let store = lock(&host.stores)[&X].clone();
    store.installed_at(held.applied);
    assert!(store.quarantined() && store.told_at() == held.told_at);
    let (marks, unread) = (Marks::default(), BTreeSet::new());
    host.votes = Some(votes::Votes::new(env, disk, marks, unread, &host.raft));
    host
}

/// Whether server 1 gives server 2 its vote in R while X still has R's keys. It is asked twice, since it looks for R in
/// the meta range at the first question.
fn votes(held: Held, knows: bool, bug: Option<RangeVariant>) -> bool {
    let (answers, _) = on_a_node(move |env: SimEnv| async move {
        let host = rebuilt(&env, held, knows, bug).await;
        let mut answers = Vec::new();
        for _ in 0..2 {
            env.clock().sleep(Duration::from_secs(1)).await;
            answers.push(asked(&env, &host, 2).await);
        }
        answers
    });
    assert_eq!(answers[0], None, "it knows nothing of R yet");
    answers[1] == Some((TERM, true))
}

/// Whether an install makes the replica of R on server 1 without a mark, once another one has taken R's keys from X.
fn takes_it_for_young(held: Held, bug: Option<RangeVariant>) -> bool {
    let (young, _) = on_a_node(move |env: SimEnv| async move {
        let host = rebuilt(&env, held, false, bug).await;
        let mut task = snapshot_task(&env, &host, &Queue::new());
        let at = Identity {
            term: TERM,
            last_index: 40,
            last_term: 2,
            take: TAKE,
        };
        let left = RangeDescriptor {
            end: right().start,
            ..described(held.generation + 1, &[1, 2, 3])
        };
        let staged = completed(&mut task, X, at);
        checkpoint_of(&env, X, 40, Some(&left), &staged).await;
        finished_with(&mut task, X, TERM, async {}).await;
        // The `raft` task has taken the new core of X, and lets go of the range.
        host.switching.switched(X);
        placeholder_streamed(&mut task, &held.right(), TERM).await;
        let store = lock(&host.stores).get(&R).cloned();
        !store.expect("a replica of R").quarantined()
    });
    young
}

/// The node votes in R, and makes its replica without a mark, where X shows that R was made after the loss. In every other
/// case it does neither, and the broken node that believes the thing in question does both.
#[test]
fn a_rebuilt_node_takes_a_range_for_young_only_where_a_replica_shows_it() {
    let both = |held, bug| [votes(held, true, bug), takes_it_for_young(held, bug)];
    let (yes, no) = ([true, true], [false, false]);
    assert_eq!(both(SHOWN, None), yes, "R was made after the loss");
    let old = Some(RangeVariant::YoungRangeMarked);
    assert_eq!(both(SHOWN, old), no, "the node before D-326");
    for (case, held, bug) in [
        (
            "a split from before the loss can lie ahead of X",
            Held {
                applied: 5,
                ..SHOWN
            },
            RangeVariant::WordProvesAtOnce,
        ),
        (
            "X waits for its word itself",
            Held {
                told_at: None,
                ..SHOWN
            },
            RangeVariant::MarkedReplicaProves,
        ),
        (
            "R was merged into X before the loss, and its late replica asks",
            Held {
                generation: 5,
                ..SHOWN
            },
            RangeVariant::ProofAtAnyGeneration,
        ),
    ] {
        assert_eq!(both(held, None), no, "{case}");
        assert_eq!(
            both(held, Some(bug)),
            yes,
            "{case}, and {bug:?} believes it"
        );
    }
}

/// The meta range has to know where R begins, or the placeholder is silent. A record of a range that has gained keys may
/// begin at one of them, and says nothing either. An install brings R's own descriptor, and that begins at R's start.
#[test]
fn a_placeholder_is_silent_where_the_meta_range_does_not_show_where_the_range_begins() {
    assert!(!votes(SHOWN, false, None), "nobody has told of R");
    let gained = Held {
        right: (4, 2),
        ..SHOWN
    };
    assert!(!votes(gained, true, None), "R has gained keys");
    assert!(
        takes_it_for_young(gained, None),
        "the install shows its start"
    );
}
