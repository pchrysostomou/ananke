//! The four entries at their apply: the real `apply` task over one replica's store, on a
//! simulated disk. Before that their proposal, by a real host and the core that leads its range.

use ananke_env::sim::{Sim, SimConfig, SimEnv};
use ananke_raft::store::PURPOSE_ABORTS;

use super::super::fence_tests::applier;
use super::super::tests::{asked_of, led_host};
use super::super::*;
use super::{abort_key, state_entry};
use crate::merge::{
    AbortRecord, Entry as Merging, MergeAbort, MergeBegin, Standing, Status, Subsume, Unfreeze,
};
use crate::open_splits::OpenSplit;

/// A split of the host's range that is open. This node has no replica of the right half.
const SPLIT: OpenSplit = OpenSplit {
    right: RangeId(8),
    index: 1,
    term: 1,
};

/// The range that the entries are applied to.
const HERE: RangeId = RangeId(4);

/// The other range of the merge.
const OTHER: u64 = 9;

/// The index of the first entry that the task is given.
const FIRST: Index = 2;

/// The generation of every range before the entries.
const GENERATION: u64 = 7;

/// `h` of an attempt that another range's log has.
const BEGUN: Index = 40;

fn voters() -> Vec<ServerId> {
    vec![ServerId(1), ServerId(2), ServerId(3)]
}

/// `[k0, k5)` in `state`.
fn here(state: RangeState) -> RangeDescriptor {
    RangeDescriptor {
        range: HERE,
        start: user_key(b"k0"),
        end: user_key(b"k5"),
        generation: GENERATION,
        voters: voters(),
        state,
        since: 0,
    }
}

/// `MergeBegin` as [`HERE`]'s leader proposes it for the range to its right.
fn begin() -> Merging {
    Merging::Begin(MergeBegin {
        right: OTHER,
        right_generation: GENERATION,
        boundary: user_key(b"k5"),
        voters: voters(),
    })
}

/// [`HERE`] after [`begin`] at `begun`.
fn merging(begun: Index) -> RangeState {
    RangeState::Merging {
        right: OTHER,
        right_generation: GENERATION,
        begun,
    }
}

fn abort(begun: Index) -> Merging {
    Merging::Abort(MergeAbort {
        right: OTHER,
        begun,
    })
}

/// `Subsume` as the leader of the range to the left sends it. It names the voters in another order than
/// the range has them, and the two are compared without it. So the record of the freeze shows whose
/// list it holds: the entry's own.
fn subsume() -> Merging {
    let mut voters = voters();
    voters.rotate_right(1);
    Merging::Subsume(Subsume {
        into: OTHER,
        into_start: user_key(b"a"),
        begun: BEGUN,
        right_generation: GENERATION,
        voters,
    })
}

/// [`HERE`] after [`subsume`] at `index`.
fn frozen(index: Index) -> RangeState {
    RangeState::Subsumed {
        into: OTHER,
        into_start: user_key(b"a"),
        begun: BEGUN,
        index,
    }
}

fn unfreeze(index: Index) -> Merging {
    Merging::Unfreeze(Unfreeze {
        from: OTHER,
        begun: BEGUN,
        index,
    })
}

/// What a replica starts from.
struct Start {
    range: RangeId,
    /// The descriptor on disk.
    held: Option<RangeDescriptor>,
    /// The one of configuration.
    configured: Option<RangeDescriptor>,
    /// The configuration in force before the first entry.
    at: Configuration,
}

impl Start {
    /// A replica of [`HERE`] in `state`, whose configuration is plain.
    fn at(state: RangeState) -> Self {
        Self {
            range: HERE,
            held: Some(here(state)),
            configured: None,
            at: Configuration::of(&voters()),
        }
    }
}

/// What the task left.
#[derive(Debug, PartialEq)]
struct Left {
    /// The events of the entries, in order.
    said: Vec<TraceEvent>,
    /// The descriptor on disk and in the host's table.
    held: Option<RangeDescriptor>,
    records: Vec<AbortRecord>,
    applied: Index,
}

/// Gives `entries` to the `apply` task of a node with one replica, from index [`FIRST`] on.
fn applied(start: Start, entries: &[Merging]) -> Left {
    applied_commands(start, entries.iter().map(Merging::command).collect())
}

/// [`applied`], for any commands.
fn applied_commands(start: Start, commands: Vec<Command>) -> Left {
    let entries = commands.iter().map(|one| Payload::Command(one.encode()));
    applied_payloads(start, entries.collect())
}

/// [`applied`], for any entries.
fn applied_payloads(start: Start, entries: Vec<Payload>) -> Left {
    let mut sim = Sim::new(SimConfig::new(11));
    let node = sim.add_node();
    let env: SimEnv = sim.env(node);
    let out: Arc<Mutex<Option<Left>>> = Arc::default();
    env.clone().spawn("test", {
        let (env, out) = (env.clone(), out.clone());
        async move { *lock(&out) = Some(run(env, start, entries).await) }
    });
    sim.run_for(Duration::from_secs(2));
    let mut left = lock(&out).take().expect("the task comes to its end");
    left.said = sim
        .trace()
        .into_iter()
        .map(|record| record.event)
        .filter(|event| {
            matches!(
                event,
                TraceEvent::RangeSubsumed { .. }
                    | TraceEvent::RangeMergeAborted { .. }
                    | TraceEvent::RangeUnfrozen { .. }
                    | TraceEvent::RangeMergeStalled { .. }
                    | TraceEvent::RangeDescriptor { .. }
                    | TraceEvent::RaftApply { .. }
            )
        })
        .collect();
    left
}

async fn run(env: SimEnv, start: Start, payloads: Vec<Payload>) -> Left {
    let range = start.range;
    let prefix = KeyPrefix::group(range.get());
    let (store, _) = RaftStore::open_dir(
        env.clone(),
        EngineConfig::new(PathBuf::from("/n1")),
        prefix.clone(),
    )
    .await
    .expect("the store opens");
    let store = Arc::new(store);
    let mut batch = WriteBatch::new();
    if let Some(held) = &start.held {
        batch.put(prefix.descriptor_key(), held.encode());
    }
    store.apply(FIRST - 1, batch).await.expect("an apply");
    let sock = env
        .net()
        .bind(SocketAddr::from(([10, 0, 0, 1], 7000)))
        .await
        .expect("a bind");
    let before = Applied {
        index: FIRST - 1,
        term: 1,
        config: start.at,
    };
    let replica = Arc::new(Mutex::new(Replica::new()));
    let applier = ServerApplier {
        meta_records: Mutex::default(),
        last_begun: Arc::default(),
        env: env.clone(),
        id: ServerId(1),
        sock: Arc::new(crate::identity::Named::plain(env.clone(), sock)),
        stores: Arc::new(Mutex::new([(range, store.clone())].into())),
        replicas: Arc::new(Mutex::new([(range, replica.clone())].into())),
        local: Queue::new(),
        snaps: Queue::new(),
        engine_dir: PathBuf::from("/n1"),
        base_dir: PathBuf::from("/n1"),
        placeholders: Arc::default(),
        node_variants: NodeVariants::correct(),
        range_variants: RangeVariants::correct(),
        cores: Variants::default(),
        descriptors: Arc::new(Mutex::new(
            start
                .held
                .iter()
                .map(|held| (range, held.clone()))
                .collect(),
        )),
        applied: Arc::new(Mutex::new([(range, before)].into())),
        id_block: 8,
        raft: RaftConfig::default(),
        switching: Arc::default(),
        marks: Marks::default(),
        configured: Arc::new(
            start
                .configured
                .iter()
                .map(|named| (range, named.clone()))
                .collect(),
        ),
    };
    let entries = (FIRST..)
        .zip(payloads)
        .map(|(index, payload)| Entry {
            term: 1,
            index,
            payload,
        })
        .collect();
    applier
        .run(ApplyJob {
            range,
            work: ApplyWork::Entries(entries),
        })
        .await;
    // No apply failed. A node would end at one, and trace it then (D-294).
    let word = |one: &Local| matches!(one, Local::Failed(_));
    if let Some(Local::Failed(error)) = applier.local.remove_first(word) {
        panic!("an apply failed: {error}");
    }
    let on_disk = store
        .engine()
        .get(&prefix.descriptor_key())
        .await
        .expect("a read")
        .map(|bytes| RangeDescriptor::decode(bytes).expect("a descriptor"));
    let in_the_table = lock(&applier.descriptors).get(&range).cloned();
    assert_eq!(on_disk, in_the_table, "the table has what the disk has");
    let span = prefix.purpose_span(PURPOSE_ABORTS);
    let version = store.engine().snapshot();
    let records: Vec<AbortRecord> = store
        .engine()
        .scan(&span.start[..]..&span.end[..], &version)
        .await
        .expect("a scan")
        .into_iter()
        .map(|(key, left_start)| {
            let number = |at: usize| u64::from_be_bytes(key[at..at + 8].try_into().expect("8"));
            let (left, begun) = (number(24), number(32));
            assert_eq!(key, abort_key(&prefix, left, begun));
            AbortRecord {
                left,
                left_start,
                begun,
            }
        })
        .collect();
    let given_up = lock(&replica).given_up.clone();
    assert_eq!(
        given_up, records,
        "the coordinator's list has what the disk has"
    );
    Left {
        said: Vec::new(),
        held: on_disk,
        records,
        applied: store.applied(),
    }
}

/// The trace of an entry at `index` that takes effect: what it did, the descriptor after it and
/// then the apply. An entry that applies as nothing has the apply alone.
fn said(
    range: RangeId,
    index: Index,
    entry: &Merging,
    took: Option<(Option<TraceEvent>, RangeDescriptor)>,
) -> Vec<TraceEvent> {
    let effect = if took.is_some() {
        ApplyEffect::Took
    } else {
        ApplyEffect::Refused
    };
    let apply = TraceEvent::RaftApply {
        server: 1,
        range: range.get(),
        index,
        entry_term: 1,
        hash: Payload::Command(entry.command().encode()).hash(),
        key: None,
        effect,
    };
    let Some((deed, held)) = took else {
        return vec![apply];
    };
    let stated = TraceEvent::RangeDescriptor {
        range: range.get(),
        index,
        applied: index,
        start: held.start,
        end: held.end,
        generation: held.generation,
        voters: held.voters.iter().map(|voter| voter.0).collect(),
        state: held.state,
    };
    deed.into_iter().chain([stated, apply]).collect()
}

/// `MergeBegin` leaves L merging, under its own index. A second copy applies as nothing: the
/// attempt keeps the index of the first.
#[test]
fn a_begin_takes_effect_once() {
    let left = applied(Start::at(RangeState::Live), &[begin(), begin()]);
    let after = here(merging(FIRST));
    let first = said(HERE, FIRST, &begin(), Some((None, after.clone())));
    let second = said(HERE, FIRST + 1, &begin(), None);
    assert_eq!(
        left,
        Left {
            said: [first, second].concat(),
            held: Some(after),
            records: Vec::new(),
            applied: FIRST + 1,
        }
    );
}

/// `Subsume` freezes R under its own index, and a second copy changes nothing. `Unfreeze` frees R,
/// and a second copy of that one applies as nothing too. The record of the freeze has the voters that the
/// entry names.
#[test]
fn a_freeze_and_its_end_take_effect_once() {
    let entries = [subsume(), subsume(), unfreeze(FIRST), unfreeze(FIRST)];
    let left = applied(Start::at(RangeState::Live), &entries);
    let subsumed = TraceEvent::RangeSubsumed {
        range: HERE.get(),
        into: OTHER,
        begun: BEGUN,
        index: FIRST,
        generation: GENERATION,
        voters: vec![3, 1, 2],
    };
    let unfrozen = TraceEvent::RangeUnfrozen {
        range: HERE.get(),
        from: OTHER,
        begun: BEGUN,
        subsumed: FIRST,
        index: FIRST + 2,
    };
    let live = here(RangeState::Live);
    let expected = [
        said(
            HERE,
            FIRST,
            &subsume(),
            Some((Some(subsumed), here(frozen(FIRST)))),
        ),
        said(HERE, FIRST + 1, &subsume(), None),
        said(
            HERE,
            FIRST + 2,
            &unfreeze(FIRST),
            Some((Some(unfrozen), live.clone())),
        ),
        said(HERE, FIRST + 3, &unfreeze(FIRST), None),
    ];
    assert_eq!(
        left,
        Left {
            said: expected.concat(),
            held: Some(live),
            records: Vec::new(),
            applied: FIRST + 3,
        }
    );
}

/// `MergeAbort` makes L live again and leaves a record that names L and the attempt. A second copy
/// writes no second one. L can begin again after it, and that attempt leaves a record of its own.
#[test]
fn an_abort_leaves_a_record_of_its_attempt() {
    let again = FIRST + 3;
    let entries = [begin(), abort(FIRST), abort(FIRST), begin(), abort(again)];
    let left = applied(Start::at(RangeState::Live), &entries);
    let aborted = |begun, index| TraceEvent::RangeMergeAborted {
        range: HERE.get(),
        right: OTHER,
        begun,
        index,
    };
    let live = here(RangeState::Live);
    let gave_up = |begun, index| Some((Some(aborted(begun, index)), live.clone()));
    let expected = [
        said(HERE, FIRST, &begin(), Some((None, here(merging(FIRST))))),
        said(HERE, FIRST + 1, &abort(FIRST), gave_up(FIRST, FIRST + 1)),
        said(HERE, FIRST + 2, &abort(FIRST), None),
        said(HERE, again, &begin(), Some((None, here(merging(again))))),
        said(HERE, again + 1, &abort(again), gave_up(again, again + 1)),
    ];
    let record = |begun| AbortRecord {
        left: HERE.get(),
        left_start: user_key(b"k0"),
        begun,
    };
    assert_eq!(
        left,
        Left {
            said: expected.concat(),
            held: Some(live),
            records: vec![record(FIRST), record(again)],
            applied: again + 1,
        }
    );
}

/// An entry that does not fit the replica's descriptor changes nothing and says nothing but that
/// it was refused: an attempt or a freeze that the range is not in, another right range, another
/// index of the freeze, a boundary where L does not end, a generation that R has left.
#[test]
fn an_entry_that_does_not_fit_applies_as_nothing() {
    let Merging::Begin(fits) = begin() else {
        unreachable!("a begin")
    };
    let Merging::Subsume(freeze) = subsume() else {
        unreachable!("a freeze")
    };
    let cases = [
        (RangeState::Live, abort(FIRST)),
        (RangeState::Live, unfreeze(FIRST)),
        (merging(1), subsume()),
        (merging(1), abort(FIRST)),
        (merging(1), unfreeze(1)),
        (frozen(1), begin()),
        (frozen(1), abort(BEGUN)),
        (frozen(1), unfreeze(FIRST)),
        (
            merging(1),
            Merging::Abort(MergeAbort {
                right: OTHER + 1,
                begun: 1,
            }),
        ),
        (
            RangeState::Live,
            Merging::Begin(MergeBegin {
                boundary: user_key(b"k6"),
                ..fits
            }),
        ),
        (
            RangeState::Live,
            Merging::Subsume(Subsume {
                right_generation: GENERATION - 1,
                ..freeze
            }),
        ),
    ];
    for (state, entry) in cases {
        let held = here(state);
        let left = applied(Start::at(held.state.clone()), std::slice::from_ref(&entry));
        assert_eq!(
            left,
            Left {
                said: said(HERE, FIRST, &entry, None),
                held: Some(held),
                records: Vec::new(),
                applied: FIRST,
            },
            "{entry:?}"
        );
    }
}

/// `MergeBegin` and `Subsume` go by the configuration at their own index, and not by the voters
/// that the descriptor names: a joint one, one with a learner and one with other voters each make
/// the entry apply as nothing.
#[test]
fn a_begin_and_a_freeze_ask_for_the_configuration_at_their_index() {
    let plain = Configuration::of(&voters());
    let others = [
        Configuration {
            new_voters: Some(vec![ServerId(1), ServerId(2), ServerId(4)]),
            ..plain.clone()
        },
        Configuration {
            learners: vec![ServerId(4)],
            ..plain.clone()
        },
        Configuration::of(&[ServerId(1), ServerId(2), ServerId(4)]),
        Configuration::of(&[ServerId(1), ServerId(2)]),
    ];
    for entry in [begin(), subsume()] {
        let took = applied(Start::at(RangeState::Live), std::slice::from_ref(&entry));
        assert_ne!(took.held, Some(here(RangeState::Live)), "{entry:?}");
        for at in &others {
            let start = Start {
                at: at.clone(),
                ..Start::at(RangeState::Live)
            };
            let left = applied(start, std::slice::from_ref(&entry));
            assert_eq!(
                left.held,
                Some(here(RangeState::Live)),
                "{entry:?} at {at:?}"
            );
            assert_eq!(left.said, said(HERE, FIRST, &entry, None));
        }
    }
}

/// A replica without a descriptor on disk starts from the one of configuration, and has one on
/// disk after the entry. One that configuration does not name either applies the entry as nothing.
#[test]
fn a_replica_without_a_descriptor_starts_from_the_configured_one() {
    let without = |configured| Start {
        held: None,
        configured,
        ..Start::at(RangeState::Live)
    };
    let left = applied(without(Some(here(RangeState::Live))), &[subsume()]);
    assert_eq!(left.held, Some(here(frozen(FIRST))));
    let left = applied(without(None), &[subsume()]);
    assert_eq!((left.held, left.applied), (None, FIRST));
    assert_eq!(left.said, said(HERE, FIRST, &subsume(), None));
}

/// The two system ranges neither merge nor split, whatever stands in their logs.
#[test]
fn a_system_range_is_neither_merged_nor_frozen() {
    for range in [ROOT_RANGE, META_RANGE] {
        for entry in [begin(), subsume()] {
            let held = RangeDescriptor {
                range,
                ..here(RangeState::Live)
            };
            let start = Start {
                range,
                held: Some(held.clone()),
                ..Start::at(RangeState::Live)
            };
            let left = applied(start, std::slice::from_ref(&entry));
            assert_eq!(left.held, Some(held), "{entry:?} in range {range:?}");
            assert_eq!(left.said, said(range, FIRST, &entry, None));
        }
    }
}

/// A frozen range applies a client's command as nothing, and the trace says that it was frozen. A
/// key outside the span of a range that serves is refused as that. Once the freeze has ended the
/// same command applies.
#[test]
fn a_command_in_a_frozen_range_applies_as_nothing_until_the_freeze_ends() {
    let put = |key: &'static [u8]| Command::Put {
        key: Bytes::from_static(key),
        value: Bytes::from_static(b"v"),
    };
    let commands = vec![
        put(b"k3"),
        put(b"k7"),
        subsume().command(),
        put(b"k3"),
        unfreeze(FIRST + 2).command(),
        put(b"k3"),
    ];
    let left = applied_commands(Start::at(RangeState::Live), commands);
    let effects: Vec<ApplyEffect> = left
        .said
        .iter()
        .filter_map(|event| match event {
            TraceEvent::RaftApply { effect, .. } => Some(*effect),
            _ => None,
        })
        .collect();
    assert_eq!(
        effects,
        [
            ApplyEffect::Applied,
            ApplyEffect::OutOfSpan,
            ApplyEffect::Took,
            ApplyEffect::Frozen,
            ApplyEffect::Took,
            ApplyEffect::Applied,
        ]
    );
}

/// `Merge` for the attempt `begun`, with `right` as the descriptor of the range that it takes in.
fn merge(right: RangeDescriptor, begun: Index) -> Merging {
    Merging::Merge(crate::merge::Merge {
        right,
        begun,
        right_index: BEGUN,
    })
}

/// A `Merge` that fails a check which every replica of L makes ends the attempt as an abort does:
/// here the entry names another range than L's own state. The abort's event names the range of the
/// state, which is the one that is frozen. A second copy finds no attempt and applies as nothing.
// D-260: `Merge` too.
#[test]
fn a_merge_that_fails_a_check_ends_its_attempt_as_an_abort_does() {
    let wrong = || merge(here(frozen(FIRST)), FIRST);
    let left = applied(Start::at(RangeState::Live), &[begin(), wrong(), wrong()]);
    let live = here(RangeState::Live);
    let aborted = TraceEvent::RangeMergeAborted {
        range: HERE.get(),
        right: OTHER,
        begun: FIRST,
        index: FIRST + 1,
    };
    let gave_up = Some((Some(aborted), live.clone()));
    let expected = [
        said(HERE, FIRST, &begin(), Some((None, here(merging(FIRST))))),
        said(HERE, FIRST + 1, &wrong(), gave_up),
        said(HERE, FIRST + 2, &wrong(), None),
    ];
    let record = AbortRecord {
        left: HERE.get(),
        left_start: user_key(b"k0"),
        begun: FIRST,
    };
    assert_eq!(
        left,
        Left {
            said: expected.concat(),
            held: Some(live),
            records: vec![record],
            applied: FIRST + 2,
        }
    );
}

/// Where every check passes on a node that has no R, L stands still before the entry: nothing is
/// written, and the trace says so once, also where a second copy stands behind the first.
// D-260: `Merge` too.
#[test]
fn a_merge_that_passes_every_check_writes_nothing_where_the_node_has_no_r() {
    let taken = RangeDescriptor {
        range: RangeId(OTHER),
        start: user_key(b"k5"),
        end: user_key(b"k9"),
        generation: GENERATION,
        voters: voters(),
        state: RangeState::Subsumed {
            into: HERE.get(),
            into_start: user_key(b"k0"),
            begun: FIRST,
            index: BEGUN,
        },
        since: 0,
    };
    let entry = || merge(taken.clone(), FIRST);
    let left = applied(Start::at(RangeState::Live), &[begin(), entry(), entry()]);
    let mut expected = said(HERE, FIRST, &begin(), Some((None, here(merging(FIRST)))));
    expected.push(TraceEvent::RangeMergeStalled {
        range: HERE.get(),
        right: OTHER,
        index: FIRST + 1,
    });
    assert_eq!(left.said, expected);
    assert_eq!(left.held, Some(here(merging(FIRST))));
    assert_eq!((left.records, left.applied), (Vec::new(), FIRST));
}

/// By `since` a range refuses every copy of a write from before its last merge (SHARD.md §3). So it stays as
/// that merge set it through whatever changes the range later: the next attempt and its abort, a
/// freeze and its end, a change of voters, and a split, whose left half is the range from then on.
// D-267
#[test]
fn since_stays_through_every_later_change_of_a_range() {
    let merged = |state| RangeDescriptor {
        since: GENERATION - 1,
        ..here(state)
    };
    let live = merged(RangeState::Live);
    let plain = Configuration::of(&[1, 2, 4].map(ServerId));
    let joint = Configuration {
        new_voters: Some(plain.voters.clone()),
        ..Configuration::of(&voters())
    };
    let moved = RangeDescriptor {
        generation: GENERATION + 1,
        voters: plain.voters.clone(),
        ..live.clone()
    };
    let half = RangeDescriptor {
        generation: GENERATION + 2,
        end: user_key(b"k3"),
        ..moved.clone()
    };
    let split = Command::Split {
        key: Bytes::from_static(b"k3"),
        right: 8,
    };
    let entry = |command: Command| Payload::Command(command.encode());
    let steps = [
        (entry(begin().command()), merged(merging(FIRST))),
        (entry(abort(FIRST).command()), live.clone()),
        (entry(subsume().command()), merged(frozen(FIRST + 2))),
        (entry(unfreeze(FIRST + 2).command()), live.clone()),
        (Payload::Config(joint), live.clone()),
        (Payload::Config(plain), moved),
        (entry(split), half),
    ];
    for (last, (entry, expected)) in steps.iter().enumerate() {
        let start = Start {
            held: Some(live.clone()),
            ..Start::at(RangeState::Live)
        };
        let entries = steps[..=last].iter().map(|(entry, _)| entry.clone());
        let left = applied_payloads(start, entries.collect());
        assert_eq!(left.held.as_ref(), Some(expected), "after {entry:?}");
    }
}

/// The operator's request and the read are no entry of a merge.
#[test]
fn only_the_entries_of_a_merge_change_a_state() {
    let last = merge(here(frozen(FIRST)), BEGUN);
    for entry in [begin(), subsume(), abort(FIRST), unfreeze(FIRST), last] {
        assert_eq!(state_entry(&entry.command()), Some(entry));
    }
    let none = [
        Command::RequestMerge { right: OTHER },
        Command::MergeStatus {
            left: OTHER,
            begun: BEGUN,
        },
        Command::DescribeRange,
    ];
    for command in none {
        assert_eq!(state_entry(&command), None, "{command:?}");
    }
}

/// Hands the host `command` for `range` and the core what the host makes of it, as the node does.
fn propose(host: &ServerHost<SimEnv>, core: &mut Raft, range: RangeId, command: Command) {
    let request = Request {
        client: 2,
        seq: core.last_index(),
        command,
    };
    let from = "10.0.0.9:7000".parse().expect("an address");
    let asked = Local::Request {
        range,
        from,
        request,
    };
    let last = core.last_index();
    core.step(host.local_input(asked, core).expect("the core is asked"));
    host.local_stepped(range, core, host.env.decision());
    assert_eq!(core.last_index(), last + 1, "the leader takes the command");
}

/// `MergeBegin` for the host of [`led_host`].
fn begin_of(live: &RangeDescriptor) -> Command {
    Command::MergeBegin {
        right: OTHER,
        right_generation: GENERATION,
        boundary: live.end.clone(),
        voters: vec![1],
    }
}

/// A leader takes no split and no change of its voters from the moment that it has proposed a
/// `MergeBegin`, though the range is live until the entry applies, and it hands its lead over to nobody. It
/// takes them again where the entry has applied as nothing, and refuses them where the range merges now.
// D-267: a hand-over too.
#[test]
fn from_the_proposal_of_a_merge_on_no_change_no_split_and_no_hand_over_is_taken() {
    let (_sim, host, mut core, live) = led_host();
    let range = live.range;
    let ids = LeaseRecord {
        run: 1,
        first: 10,
        last: 19,
    };
    assert!(lock(&host.ids).adopt(&ids, false));
    let mut seq = 0;
    let mut ask = |core: &Raft| {
        [
            Command::Change { voters: vec![1, 2] },
            Command::MoveReplica {
                generation: live.generation,
                from: 1,
                to: 2,
            },
            Command::Split {
                key: Bytes::from_static(b"k5"),
                right: 0,
            },
            Command::Transfer { to: 2 },
        ]
        .map(|command| {
            seq += 1;
            asked_of(&host, core, range, seq, command)
        })
    };
    let refused = |own: &RangeDescriptor| {
        let mismatch = Reply::RangeMismatch {
            descriptors: vec![own.encode()],
        };
        let not_live = Reply::Outcome(Outcome::Refused(SplitRefusal::NotLive));
        [mismatch.clone(), mismatch.clone(), not_live, mismatch].map(|reply| (false, Some(reply)))
    };
    let done = Some(Reply::Outcome(Outcome::Done));
    let taken = [(true, None), (true, None), (true, None), (true, done)];

    assert_eq!(ask(&core), taken, "before the merge");
    propose(&host, &mut core, range, begin_of(&live));
    assert_eq!(ask(&core), refused(&live), "the entry has not applied");
    core.step(Input::Applied(core.commit()));
    assert_eq!(ask(&core), taken, "the entry applied as nothing");
    let own = RangeDescriptor {
        state: merging(core.last_index()),
        ..live.clone()
    };
    lock(&host.descriptors).insert(range, own.clone());
    assert_eq!(ask(&core), refused(&own), "the range merges");
}

/// What a leader has proposed in an earlier term says nothing of this one: another leader's entries
/// may stand there, or none.
#[test]
fn a_merge_begin_of_an_earlier_term_holds_nothing_back() {
    let (_sim, host, core, live) = led_host();
    let ahead = core.last_index() + 1;
    let may = |term| host.may_change(live.range, Some((ahead, term)), &core);
    assert!(!may(core.term()));
    assert!(may(core.term() - 1));
    assert!(host.may_change(live.range, None, &core));
}

/// A split that stands behind a `MergeBegin` in the log finds the range merging, and applies as
/// nothing. A new leader can propose one before it has applied the entry. The merge goes on, and
/// its abort still finds the attempt.
#[test]
fn a_split_of_a_merging_range_is_refused_at_its_apply() {
    let split = || Command::Split {
        key: Bytes::from_static(b"k3"),
        right: 9,
    };
    let start = || Start::at(RangeState::Live);
    let left = applied_commands(start(), vec![begin().command(), split()]);
    assert_eq!(left.held, Some(here(merging(FIRST))));
    assert_eq!(left.applied, FIRST + 1);
    let left = applied_commands(
        start(),
        vec![begin().command(), split(), abort(FIRST).command()],
    );
    let effects: Vec<ApplyEffect> = left
        .said
        .iter()
        .filter_map(|event| match event {
            TraceEvent::RaftApply { effect, .. } => Some(*effect),
            _ => None,
        })
        .collect();
    assert_eq!(
        effects,
        [ApplyEffect::Took, ApplyEffect::Refused, ApplyEffect::Took]
    );
    assert_eq!(left.held, Some(here(RangeState::Live)));
    assert_eq!(left.records.len(), 1);
}

/// A copy of a write whose entry is on its way hears nothing, whether the range is frozen or free
/// again: the entry gives the one answer. Once the entry has applied in the freeze, with no effect,
/// the next copy is answered: by the frozen range's refusal, and in the free one by an entry of its
/// own.
// D-267
#[test]
fn a_copy_of_a_write_that_a_freeze_refused_is_answered_once_its_entry_has_applied() {
    let (_sim, host, core, live) = led_host();
    let last = core.last_index();
    let place = (last, core.term_at(last).expect("the log's last entry"));
    let replica = lock(&host.replicas).get(&live.range).cloned();
    let replica = replica.expect("the host's replica");
    for (seq, state) in (0..).zip([frozen(FIRST), RangeState::Live]) {
        let own = RangeDescriptor {
            state,
            ..live.clone()
        };
        lock(&host.descriptors).insert(own.range, own.clone());
        lock(&replica)
            .proposed
            .insert((1, seq), crate::once::Places::of(place));
        let ask = || {
            let put = Command::Put {
                key: Bytes::from_static(b"k3"),
                value: Bytes::from_static(b"v"),
            };
            asked_of(&host, &core, own.range, seq, put)
        };
        assert_eq!(ask(), (false, None), "{own:?}");
        applier(&host).entry_leaves_record(own.range, place);
        let refused = Reply::RangeMismatch {
            descriptors: vec![own.encode()],
        };
        let answered = if own.state.is_subsumed() {
            (false, Some(refused))
        } else {
            (true, None)
        };
        assert_eq!(ask(), answered, "{own:?}");
    }
}

/// A leader that waits for a new server to catch up has a change of its voters under way, and no
/// entry in its log says so. It proposes no `MergeBegin` then. The other entries of a merge change
/// no voters and ask for none.
#[test]
fn a_merge_does_not_begin_while_a_change_is_under_way() {
    let (_sim, host, mut core, live) = led_host();
    core.step(Input::Change(vec![ServerId(1), ServerId(2)]));
    assert!(core.changing());
    assert!(
        core.membership().new_voters.is_none(),
        "server 2 catches up"
    );
    let reason = SplitRefusal::ConfigurationChanging;
    assert_eq!(
        asked_of(&host, &core, live.range, 1, begin_of(&live)),
        (false, Some(Reply::Outcome(Outcome::Refused(reason))))
    );
    let abort = Command::MergeAbort {
        right: OTHER,
        begun: 4,
    };
    assert_eq!(asked_of(&host, &core, live.range, 2, abort), (true, None));
}

/// `Subsume` for the host of [`led_host`], as a coordinator that has read `live` sends it.
fn subsume_of(live: &RangeDescriptor) -> Command {
    Command::Subsume {
        into: OTHER,
        into_start: user_key(b"a"),
        begun: BEGUN,
        right_generation: live.generation,
        voters: vec![1],
    }
}

/// What the leader of a range says to an entry of a merge that a split keeps back. Nothing is
/// proposed.
fn split_open() -> (bool, Option<Reply>) {
    let reason = SplitRefusal::SplitOpen;
    (false, Some(Reply::Outcome(Outcome::Refused(reason))))
}

/// The leader of a range with an open split proposes neither the entry that begins a merge with the
/// range to its right nor the one that freezes it, and says why. An attempt that is under way ends
/// as ever.
// D-262
#[test]
fn a_range_with_an_open_split_neither_merges_nor_is_frozen() {
    let (_sim, host, core, live) = led_host();
    let ask = |seq, command| asked_of(&host, &core, live.range, seq, command);
    host.switching.open.set(live.range, vec![SPLIT]);
    assert_eq!(ask(1, begin_of(&live)), split_open());
    assert_eq!(ask(2, subsume_of(&live)), split_open());
    let taken = (true, None);
    let abort = Command::MergeAbort {
        right: OTHER,
        begun: 4,
    };
    assert_eq!(ask(3, abort), taken);
    let unfreeze = Command::Unfreeze {
        from: OTHER,
        begun: BEGUN,
        index: 5,
    };
    assert_eq!(ask(4, unfreeze), taken);
    host.switching.open.set(live.range, Vec::new());
    assert_eq!(ask(5, begin_of(&live)), taken);
    assert_eq!(ask(6, subsume_of(&live)), taken);
}

/// What closes a split leaves the list as it is where another task holds the range, and a quiet
/// right half brings no second chance. So the leader looks at how far its node has the right half.
/// The state at the split's own entry is the one that the split made, and says nothing.
// D-262
#[test]
fn a_split_that_the_list_alone_calls_open_keeps_no_merge_back() {
    let (mut sim, host, core, live) = led_host();
    host.switching.open.set(live.range, vec![SPLIT]);
    // One store serves both here: only how far it has applied is read.
    let store = lock(&host.stores).get(&live.range).cloned();
    let store = store.expect("a store");
    lock(&host.stores).insert(SPLIT.right, store.clone());
    for (index, expected) in [(SPLIT.index, split_open()), (SPLIT.index + 1, (true, None))] {
        let store = store.clone();
        host.env.clone().spawn("apply", async move {
            let applied = store.apply(index, WriteBatch::new()).await;
            applied.expect("the entry applies");
        });
        sim.run_for(Duration::from_millis(100));
        let ask = |seq, command| asked_of(&host, &core, live.range, seq, command);
        assert_eq!(ask(index, begin_of(&live)), expected, "{index}");
        assert_eq!(ask(index + 5, subsume_of(&live)), expected, "{index}");
    }
}

/// A split that stands in the log and has not applied here is on no list. An entry of a merge that
/// names the range as that split leaves it would come after it, and take effect with the split open.
/// The leader keeps it back. One that names the range as it was before applies as nothing, and is
/// proposed.
// D-262
#[test]
fn an_entry_that_fits_the_range_only_after_a_split_is_kept_back() {
    let (_sim, host, core, live) = led_host();
    let ask = |seq, command| asked_of(&host, &core, live.range, seq, command);
    let as_named = |end: &[u8], generation| RangeDescriptor {
        end: user_key(end),
        generation,
        ..live.clone()
    };
    let split = as_named(b"k5", live.generation + 1);
    assert_eq!(ask(1, begin_of(&split)), split_open());
    assert_eq!(ask(2, subsume_of(&split)), split_open());
    let before = as_named(b"m", live.generation - 1);
    assert_eq!(ask(3, begin_of(&before)), (true, None));
    assert_eq!(ask(4, subsume_of(&before)), (true, None));
}

/// `MergeStatus` for the attempt `begun` of the other range.
fn status_of(begun: Index) -> Command {
    Command::MergeStatus { left: OTHER, begun }
}

/// A range that is asked how it stands in an attempt answers with what its table says and with what
/// its core had under way. The `apply` task writes an abort's record to the table before it traces
/// the abort. In between the asker hears nothing. It hears of an open split too, also where the
/// range is frozen: a snapshot that comes after the freeze can still name one.
#[test]
fn a_range_tells_how_an_attempt_stands_once_the_trace_has_it() {
    let (mut sim, host, mut core, live) = led_host();
    let range = live.range;
    let own = RangeDescriptor {
        state: frozen(FIRST),
        ..live
    };
    lock(&host.descriptors).insert(range, own.clone());
    host.switching.open.set(range, vec![SPLIT]);
    core.step(Input::Change(vec![ServerId(1), ServerId(2)]));
    assert!(core.changing());
    let look = |begun| host.first_looks(range, &status_of(begun), &core);
    let questions = [BEGUN, BEGUN + 1].map(|begun| look(begun).expect("a question"));
    let host = Arc::new(host);
    let said = Arc::new(Mutex::new(Vec::new()));
    host.env.clone().spawn("ask", {
        let (host, own, said) = (host.clone(), own.clone(), said.clone());
        async move {
            let store = lock(&host.stores).get(&range).cloned().expect("a store");
            let mut writes = WriteBatch::new();
            writes.put(store.prefix().descriptor_key(), own.encode());
            writes.put(abort_key(store.prefix(), OTHER, BEGUN), own.start.clone());
            let before = store.apply(FIRST - 1, WriteBatch::new()).await;
            before.expect("the entry before");
            store.apply(FIRST, writes).await.expect("the batch");
            for noted in [FIRST - 1, FIRST] {
                let applied = Applied {
                    index: noted,
                    term: 1,
                    config: Configuration::default(),
                };
                lock(&host.applied).insert(range, applied);
                for question in questions {
                    let standing = host.standing(range, question, &store).await;
                    lock(&said).push(standing.expect("the table is read"));
                }
            }
            host.switching.open.set(range, Vec::new());
            let standing = host.standing(range, questions[0], &store).await;
            lock(&said).push(standing.expect("the table is read"));
        }
    });
    sim.run_for(Duration::from_millis(100));
    let answer = |named, open| {
        Some(Standing {
            status: Status {
                frozen: named,
                changing: true,
                open,
                right: own.clone(),
            },
            given_up: named,
        })
    };
    let [this, other] = [answer(true, true), answer(false, true)];
    let closed = answer(true, false);
    assert_eq!(*lock(&said), [None, None, this, other, closed]);
}

/// A server that does not lead takes the question back and names the leader, as for a read of the
/// descriptor. Whoever asked would wait otherwise.
#[test]
fn a_question_that_the_core_refuses_is_answered() {
    let mut replica = Replica::new();
    let from: SocketAddr = "10.0.0.9:7000".parse().expect("an address");
    let request = Request {
        client: 2,
        seq: 5,
        command: status_of(BEGUN),
    };
    replica.register_read(from, request, None);
    assert_eq!(replica.refuse(false), Some((from, 2, 5)));
    assert!(replica.reads.is_empty());
}

#[test]
fn an_answer_about_an_attempt_survives_the_wire() {
    for facts in 0..16_u8 {
        let standing = Standing {
            status: Status {
                frozen: facts & 1 != 0,
                changing: facts & 2 != 0,
                open: facts & 8 != 0,
                right: here(frozen(FIRST)),
            },
            given_up: facts & 4 != 0,
        };
        let bytes = standing.encode();
        assert_eq!(bytes[0], facts);
        assert_eq!(Standing::decode(bytes).expect("an answer"), standing);
    }
    let mut unknown = vec![16];
    unknown.extend_from_slice(&here(RangeState::Live).encode());
    for bytes in [Bytes::new(), unknown.into(), Bytes::from_static(&[1, 2])] {
        assert!(Standing::decode(bytes).is_err());
    }
}
