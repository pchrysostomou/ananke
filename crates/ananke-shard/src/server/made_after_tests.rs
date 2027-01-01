//! Which range a node whose engine a re-seed built takes for one that was made after its loss ([`crate::made_after`]).
//!
//! Server 1 is the node. It holds [`X`], whose span has all the keys of [`R`]. Server 2 asks it for its vote in R, or an
//! install takes the keys from X and another one brings R. The courses of the simulator show the same with three nodes.
//! What they bring about on few seeds or on none is asked here of the node by itself.
// D-326

use ananke_env::NodeId;
use ananke_env::sim::{Sim, SimConfig, SimEnv};
use ananke_raft::store::PURPOSE_META;

use super::collection_tests::{X, described, server_one, server_over, snapshot_task};
use super::promise_tests::{R, TERM, asked, right};
use super::*;
use crate::install::tests::{
    TAKE, checkpoint_of, completed, finished_with, on_a_node, placeholder_streamed,
};
use crate::made_after::Known;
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
    /// Whether X is frozen for a merge, by the entry at 5, which lies before the one that its word names.
    frozen: bool,
    /// The generation of R, and since which one it has keys that a merge gave it. An install brings them, and the
    /// node's replica of the meta range has them.
    right: (u64, u64),
}

/// X got its word as its log ended at 6, and has applied that. R was split off behind it.
const SHOWN: Held = Held {
    generation: 3,
    told_at: Some(6),
    applied: 6,
    frozen: false,
    right: (4, 0),
};

impl Held {
    fn left(self) -> RangeDescriptor {
        let frozen = RangeState::Subsumed {
            into: 5,
            into_start: Bytes::from_static(b"a"),
            begun: 3,
            index: 5,
        };
        let state = if self.frozen {
            frozen
        } else {
            RangeState::Live
        };
        RangeDescriptor {
            state,
            ..described(self.generation, &[1, 2, 3])
        }
    }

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
    let (mut host, _) = server_one(env, &held.left(), &Queue::new()).await;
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
    opens(env, &mut host, bug).await;
    let store = lock(&host.stores)[&X].clone();
    store.installed_at(held.applied);
    assert!(store.quarantined() && store.told_at() == held.told_at);
    host
}

/// Opens the ranges of `host` from its disk, as a start of a node with `bug` does that lost its engine once.
async fn opens(env: &SimEnv, host: &mut ServerHost<SimEnv>, bug: Option<RangeVariant>) {
    host.on_a_reseed = true;
    host.raft.names_stores = true;
    host.raft.rebuilt_stores_vote = true;
    host.range_variants = RangeVariants::of(bug.as_slice());
    let disk = lock(&host.stores)[&X].clone();
    for range in [X, META_RANGE] {
        let store = disk.open_sibling(KeyPrefix::group(range.get())).await;
        let (store, _) = store.expect("the store of a range");
        lock(&host.stores).insert(range, Arc::new(store));
    }
    let (marks, unread) = (Marks::default(), BTreeSet::new());
    host.votes = Some(votes::Votes::new(env, disk, marks, unread, &host.raft));
}

/// The server's second answer to server 2, which asks twice for its vote in R: it looks for R in the meta range at the
/// first question, and knows nothing of R before.
async fn votes_when_asked_again(env: &SimEnv, host: &ServerHost<SimEnv>) -> bool {
    let mut answers = Vec::new();
    for _ in 0..2 {
        env.clock().sleep(Duration::from_secs(1)).await;
        answers.push(asked(env, host, 2).await);
    }
    assert_eq!(answers[0], None, "it knows nothing of R yet");
    answers[1] == Some((TERM, true))
}

/// An install brings X as `of` describes it, from the state at `last_index`.
async fn installs(
    env: &SimEnv,
    host: &ServerHost<SimEnv>,
    task: &mut install::Task<SimEnv>,
    (of, last_index): (&RangeDescriptor, Index),
) {
    let at = Identity {
        term: TERM,
        last_index,
        last_term: 2,
        take: TAKE,
    };
    let staged = completed(task, X, at);
    checkpoint_of(env, X, last_index, Some(of), &staged).await;
    finished_with(task, X, TERM, async {}).await;
    // The `raft` task has taken the new core of X, and lets go of the range.
    host.switching.switched(X);
}

/// X once it has given R's keys away.
fn cut(held: Held) -> RangeDescriptor {
    RangeDescriptor {
        end: right().start,
        ..described(held.generation + 1, &[1, 2, 3])
    }
}

/// Whether an install makes the replica of R without a mark.
async fn makes_it_young(
    host: &ServerHost<SimEnv>,
    task: &mut install::Task<SimEnv>,
    held: Held,
) -> bool {
    placeholder_streamed(task, &held.right(), TERM).await;
    let store = lock(&host.stores).get(&R).cloned();
    !store.expect("a replica of R").quarantined()
}

/// Whether server 1 gives server 2 its vote in R while X still has R's keys.
fn votes(held: Held, knows: bool, bug: Option<RangeVariant>) -> bool {
    let (votes, _) = on_a_node(move |env: SimEnv| async move {
        let host = rebuilt(&env, held, knows, bug).await;
        votes_when_asked_again(&env, &host).await
    });
    votes
}

/// Whether an install makes the replica of R on server 1 without a mark, once another one has taken R's keys from X.
fn takes_it_for_young(held: Held, bug: Option<RangeVariant>) -> bool {
    let (young, _) = on_a_node(move |env: SimEnv| async move {
        let host = rebuilt(&env, held, false, bug).await;
        let mut task = snapshot_task(&env, &host, &Queue::new());
        installs(&env, &host, &mut task, (&cut(held), 40)).await;
        makes_it_young(&host, &mut task, held).await
    });
    young
}

/// Whether the node still has its note of R's keys once an install brings X as it is, after X has had those keys a second
/// time, as `again` has it.
fn keeps_its_note(again: Held, bug: Option<RangeVariant>) -> bool {
    let (keeps, _) = on_a_node(move |env: SimEnv| async move {
        let host = rebuilt(&env, SHOWN, false, bug).await;
        let mut task = snapshot_task(&env, &host, &Queue::new());
        installs(&env, &host, &mut task, (&cut(SHOWN), 40)).await;
        let of_r = Known::of_descriptor(&again.right());
        let made_after = &host.switching.made_after;
        assert!(made_after.proves(&of_r, host.range_variants), "a note");
        lock(&host.descriptors).insert(X, again.left());
        let live = described(again.generation + 1, &[1, 2, 3]);
        installs(&env, &host, &mut task, (&live, 50)).await;
        made_after.proves(&of_r, host.range_variants)
    });
    keeps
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
        (
            "X was frozen before its word, and R can have been made in the range that took it in",
            Held {
                frozen: true,
                ..SHOWN
            },
            RangeVariant::FrozenReplicaProves,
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

/// A note goes once a replica here shows as much. A frozen one shows nothing, so the note stays beside it.
#[test]
fn a_note_stays_while_only_a_frozen_replica_has_its_keys() {
    let again = Held {
        generation: 6,
        right: (9, 0),
        ..SHOWN
    };
    let frozen = Held {
        frozen: true,
        ..again
    };
    let believes = Some(RangeVariant::FrozenReplicaProves);
    assert!(!keeps_its_note(again, None), "X shows it by itself");
    assert!(keeps_its_note(frozen, None), "a frozen X shows nothing");
    let keeps = keeps_its_note(frozen, believes);
    assert!(!keeps, "FrozenReplicaProves drops the note");
}

/// Runs `body` on `node` and takes what it returns.
fn on<T, F>(sim: &mut Sim, node: NodeId, body: impl FnOnce(SimEnv) -> F) -> T
where
    T: Send + 'static,
    F: std::future::Future<Output = T> + Send + 'static,
{
    let (env, out) = (sim.env(node), Arc::new(Mutex::new(None)));
    let (body, into) = (body(env.clone()), out.clone());
    env.spawn("test", async move {
        let value = body.await;
        *lock(&into) = Some(value);
    });
    sim.run_for(Duration::from_secs(60));
    let value = lock(&out).take();
    value.expect("it ends within a minute")
}

/// An install takes R's keys from X, and the node goes down. What it shows of R from there on it has from its disk.
#[test]
fn a_part_that_an_install_took_away_shows_a_young_range_after_a_start_too() {
    let mut sim = Sim::new(SimConfig::new(3));
    let node = sim.add_node();
    on(&mut sim, node, |env| async move {
        let host = rebuilt(&env, SHOWN, true, None).await;
        let mut task = snapshot_task(&env, &host, &Queue::new());
        installs(&env, &host, &mut task, (&cut(SHOWN), 40)).await;
    });
    sim.crash(node);
    sim.restart(node);
    let (left, votes, young) = on(&mut sim, node, |env| async move {
        let (directory, prefix) = (PathBuf::from("/n1"), KeyPrefix::group(X.get()));
        let store = RaftStore::open_dir(env.clone(), EngineConfig::new(directory), prefix);
        let (store, _) = store.await.expect("the store opens");
        let left = store.engine().get(&store.prefix().descriptor_key()).await;
        let left = left.expect("a read").expect("a descriptor of X");
        let left = RangeDescriptor::decode(left).expect("a descriptor");
        let (mut host, _) = server_over(&env, 1, &left, store, &Queue::new()).await;
        opens(&env, &mut host, None).await;
        let store = lock(&host.stores)[&X].clone();
        let gone = made_after::recorded(&store).await.expect("a list");
        host.switching.made_after.set(X, gone);
        let votes = votes_when_asked_again(&env, &host).await;
        let mut task = snapshot_task(&env, &host, &Queue::new());
        (left, votes, makes_it_young(&host, &mut task, SHOWN).await)
    });
    assert_eq!(left, cut(SHOWN), "X has let go of R's keys");
    assert!(votes, "the vote rests on the note that is on the disk");
    assert!(young, "so does the install that makes R without a mark");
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
