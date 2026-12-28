//! The fence of a merge in the server (SHARD.md §3). A write from before the last merge that gave
//! its range keys is refused when it is received, and again when its entry applies.
// D-267

use ananke_env::sim::{Sim, SimEnv};

use super::tests::led_host;
use super::*;

const KEY: &[u8] = b"k3";
/// The generation of the merge that gave the range keys.
const MERGE: u64 = 6;

fn put(value: &'static [u8]) -> Command {
    Command::Put {
        key: Bytes::from_static(KEY),
        value: Bytes::from_static(value),
    }
}

fn named(generation: u64, write: Command) -> Command {
    let write = Box::new(write);
    Command::WriteAt { generation, write }
}

/// What a leader does with a write that names `generation`: the bytes of the entry that it hands to
/// its core, the descriptors of its refusal, or nothing.
fn hears(
    host: &ServerHost<SimEnv>,
    core: &Raft,
    (seq, generation): (u64, u64),
    command: Command,
) -> Option<Result<Bytes, Vec<RangeDescriptor>>> {
    let from = SocketAddr::from(([10, 9, 0, 1], 9000));
    let asked = Local::Write {
        range: RangeId(2),
        generation,
        from,
        request: Request {
            client: 1,
            seq,
            command,
        },
    };
    let input = host.local_input(asked, core);
    let answer = host.answers.remove_first(|_| true);
    assert!(host.answers.is_empty(), "a request is answered once");
    match (input, answer) {
        (Some(Input::Propose(entry)), None) => Some(Ok(entry)),
        (None, Some((to, bytes))) => {
            assert_eq!(to, from);
            let answer = RangedResponse::decode(bytes).expect("the answer decodes");
            let Reply::RangeMismatch { descriptors } = answer.response.reply else {
                panic!("not a refusal: {:?}", answer.response.reply);
            };
            let read = |bytes| RangeDescriptor::decode(bytes).expect("a descriptor");
            Some(Err(descriptors.into_iter().map(read).collect()))
        }
        (None, None) => None,
        _ => panic!("an entry or a refusal, and not both"),
    }
}

/// [`hears`], of a write that the leader does something with.
fn asks(
    host: &ServerHost<SimEnv>,
    core: &Raft,
    named: (u64, u64),
    command: Command,
) -> Result<Bytes, Vec<RangeDescriptor>> {
    hears(host, core, named, command).expect("an entry or a refusal")
}

/// The `apply` task of the host's node, on the host's tables.
pub(super) fn applier(host: &ServerHost<SimEnv>) -> ServerApplier<SimEnv> {
    ServerApplier {
        meta_records: Mutex::default(),
        last_begun: host.last_begun.clone(),
        env: host.env.clone(),
        id: host.id,
        sock: host.sock.clone(),
        stores: host.stores.clone(),
        replicas: host.replicas.clone(),
        local: Queue::new(),
        snaps: Queue::new(),
        engine_dir: PathBuf::from("/n1"),
        base_dir: PathBuf::from("/n1"),
        placeholders: Arc::default(),
        node_variants: NodeVariants::correct(),
        range_variants: host.range_variants,
        cores: Variants::default(),
        descriptors: host.descriptors.clone(),
        applied: host.applied.clone(),
        id_block: 8,
        raft: RaftConfig::default(),
        switching: host.switching.clone(),
        marks: Marks::default(),
        configured: Arc::default(),
    }
}

/// What the host's node makes of `entries`, which stand in the log from `first` on, while `own` is
/// the range's descriptor on the disk and in the table: the effect of each in the trace, and the
/// value of the key behind them.
fn apply(
    sim: &mut Sim,
    host: &ServerHost<SimEnv>,
    own: &RangeDescriptor,
    (first, entries): (Index, Vec<Bytes>),
) -> (Vec<ApplyEffect>, Option<Bytes>) {
    let range = own.range;
    lock(&host.descriptors).insert(range, own.clone());
    let store = lock(&host.stores).get(&range).cloned().expect("a store");
    let entries = (first..)
        .zip(entries)
        .map(|(index, bytes)| Entry {
            term: 1,
            index,
            payload: Payload::Command(bytes),
        })
        .collect();
    let mut batch = WriteBatch::new();
    batch.put(store.prefix().descriptor_key(), own.encode());
    let out: Arc<Mutex<Option<Option<Bytes>>>> = Arc::default();
    host.env.clone().spawn("apply", {
        let (applier, out) = (applier(host), out.clone());
        async move {
            store.apply(first - 1, batch).await.expect("an apply");
            let work = ApplyWork::Entries(entries);
            applier.run(ApplyJob { range, work }).await;
            let value = store.engine().get(&user_key(KEY)).await.expect("a read");
            *lock(&out) = Some(value);
        }
    });
    let before = sim.trace_len();
    sim.run_for(Duration::from_secs(2));
    let effects = sim
        .trace_from(before)
        .into_iter()
        .filter_map(|record| match record.event {
            TraceEvent::RaftApply { effect, .. } => Some(effect),
            _ => None,
        })
        .collect();
    let value = lock(&out).take().expect("the task comes to its end");
    (effects, value)
}

/// [`apply`], on a node of its own.
fn applies(
    own: &RangeDescriptor,
    variants: &[RangeVariant],
    entries: Vec<Bytes>,
) -> (Vec<ApplyEffect>, Option<Bytes>) {
    let (mut sim, mut host, _core, _own) = led_host();
    host.range_variants = RangeVariants::of(variants);
    apply(&mut sim, &host, own, (2, entries))
}

/// The leader refuses a write that names a generation from before the merge, with its descriptor. It
/// takes one from after, and its entry says what the client went by.
#[test]
fn a_write_from_before_a_merge_is_refused_at_its_receipt() {
    let (_sim, mut host, core, own) = led_host();
    let merged = RangeDescriptor {
        generation: MERGE + 1,
        since: MERGE,
        ..own
    };
    lock(&host.descriptors).insert(merged.range, merged.clone());
    for (seq, generation) in [(1, 0), (2, MERGE - 1)] {
        let answer = asks(&host, &core, (seq, generation), put(b"v"));
        assert_eq!(answer, Err(vec![merged.clone()]), "named at {generation}");
    }
    for (seq, generation) in [(3, MERGE), (4, MERGE + 1)] {
        let answer = asks(&host, &core, (seq, generation), put(b"v"));
        assert_eq!(answer, Ok(named(generation, put(b"v")).encode()));
    }
    host.range_variants = RangeVariants::of(&[RangeVariant::MergeWithoutTheFence]);
    let answer = asks(&host, &core, (5, MERGE - 1), put(b"v"));
    assert_eq!(
        answer,
        Ok(put(b"v").encode()),
        "without the fence it gets in"
    );
}

/// A range that never merged asks no write, and its log has the bytes that it always had.
#[test]
fn a_range_that_never_merged_asks_nobody() {
    let (_sim, host, core, own) = led_host();
    for (seq, generation) in [(1, 0), (2, own.generation), (3, 90)] {
        let answer = asks(&host, &core, (seq, generation), put(b"v"));
        assert_eq!(answer, Ok(put(b"v").encode()), "named at {generation}");
    }
    let entries = vec![put(b"v").encode()];
    let applied = (vec![ApplyEffect::Applied], Some(Bytes::from_static(b"v")));
    assert_eq!(applies(&own, &[], entries), applied);
}

/// Only a leader makes the form that a write has in the log. A client that sends it is refused, also
/// one whose number would pass.
#[test]
fn a_client_cannot_send_the_form_of_the_entry() {
    let (_sim, host, core, own) = led_host();
    let answer = asks(&host, &core, (1, 90), named(90, put(b"v")));
    assert_eq!(answer, Err(vec![own]));
}

/// A leader that has not applied the merge yet takes the late copy in, and its entry stands behind
/// the merge. Every replica refuses it there. So it does with a write whose client knew of the merge
/// already. The entry of a leader that has applied the merge passes.
#[test]
fn what_a_lagging_leader_takes_in_is_refused_at_its_apply() {
    let (_sim, host, core, own) = led_host();
    let late = asks(&host, &core, (1, MERGE - 1), put(b"late")).expect("the leader lags");
    let ahead = asks(&host, &core, (2, MERGE), put(b"ahead")).expect("the leader lags");
    let merged = RangeDescriptor {
        generation: MERGE,
        since: MERGE,
        ..own
    };
    lock(&host.descriptors).insert(merged.range, merged.clone());
    let after = asks(&host, &core, (3, MERGE), put(b"after")).expect("from after the merge");
    let entries = vec![after, late, ahead, named(MERGE - 1, put(b"named")).encode()];
    let (effects, value) = applies(&merged, &[], entries.clone());
    let fenced = ApplyEffect::Fenced;
    assert_eq!(effects, [ApplyEffect::Applied, fenced, fenced, fenced]);
    assert_eq!(value, Some(Bytes::from_static(b"after")));

    let (effects, value) = applies(&merged, &[RangeVariant::MergeWithoutTheFence], entries);
    assert_eq!(effects, [ApplyEffect::Applied; 4], "each of them writes");
    assert_eq!(value, Some(Bytes::from_static(b"named")));
}

/// The trace says that a write was fenced only where nothing else speaks against it.
#[test]
fn a_key_out_of_the_span_and_a_frozen_range_keep_their_words() {
    let (_sim, _host, _core, own) = led_host();
    let moved = RangeDescriptor {
        end: user_key(b"k2"),
        generation: MERGE,
        since: MERGE,
        ..own
    };
    let frozen = RangeDescriptor {
        end: user_key(b"kz"),
        state: RangeState::Subsumed {
            into: 1,
            into_start: user_key(b"a"),
            begun: 7,
            index: 1,
        },
        ..moved.clone()
    };
    for (own, word) in [
        (moved, ApplyEffect::OutOfSpan),
        (frozen, ApplyEffect::Frozen),
    ] {
        let applied = applies(&own, &[], vec![put(b"v").encode()]);
        assert_eq!(applied, (vec![word], None));
    }
}

/// The leader's core takes `entry`, which the host has just made of a request. The place of it.
fn takes(host: &ServerHost<SimEnv>, core: &mut Raft, entry: Bytes) -> (Index, Term) {
    let last = core.last_index();
    core.step(Input::Propose(entry));
    host.local_stepped(RangeId(2), core, host.env.decision());
    assert_eq!(core.last_index(), last + 1, "the leader takes it");
    (last + 1, core.term())
}

/// Client 1's write number 1, which names `generation`. The leader has proposed it, and its replica
/// refuses it at the apply, with the word `effect`, since its descriptor is `own` by then. The client
/// has had that answer.
fn refused(
    variants: &[RangeVariant],
    generation: u64,
    (own, word): (&RangeDescriptor, ApplyEffect),
) -> (ServerHost<SimEnv>, Raft) {
    let (mut sim, mut host, mut core, _own) = led_host();
    host.range_variants = RangeVariants::of(variants);
    let entry = asks(&host, &core, (1, generation), put(b"v")).expect("the leader takes it");
    let (index, _) = takes(&host, &mut core, entry.clone());
    let silence = hears(&host, &core, (1, generation), put(b"v"));
    assert_eq!(silence, None, "the entry is on its way");
    let effects = apply(&mut sim, &host, own, (index, vec![entry]));
    assert_eq!(effects, (vec![word], None));
    let answers = sim.trace().into_iter().filter(|record| {
        matches!(
            record.event,
            TraceEvent::RangeMismatchSent {
                client: 1,
                seq: 1,
                at: MismatchAt::Apply,
                ..
            }
        )
    });
    assert_eq!(answers.count(), 1, "one answer");
    core.step(Input::Applied(core.commit()));
    (host, core)
}

/// The range as [`led_host`] makes it, and that range frozen for a merge.
fn live_and_frozen() -> [RangeDescriptor; 2] {
    let (_sim, _host, _core, live) = led_host();
    let frozen = RangeState::Subsumed {
        into: 1,
        into_start: user_key(b"a"),
        begun: 7,
        index: 1,
    };
    let state = frozen;
    [live.clone(), RangeDescriptor { state, ..live }]
}

/// A write whose entry finds the range frozen has no effect, and its client goes again under the
/// same number, since the freeze can end. The range refuses that as long as it is frozen. Once it
/// is free, one copy is proposed, and the others hear nothing: that entry gives the one answer. So
/// it is also where the first one is a late copy of the network's.
#[test]
fn a_write_that_a_freeze_refused_goes_again_under_its_number() {
    let [live, frozen] = live_and_frozen();
    let named = live.generation;
    let next = |variants: &[RangeVariant]| {
        let (host, mut core) = refused(variants, named, (&frozen, ApplyEffect::Frozen));
        let try_it = |core: &Raft| hears(&host, core, (1, named), put(b"v"));
        let in_the_freeze = try_it(&core);
        lock(&host.descriptors).insert(live.range, live.clone());
        let after = try_it(&core);
        if let Some(Ok(entry)) = after.clone() {
            takes(&host, &mut core, entry);
            assert_eq!(try_it(&core), None, "the second entry is on its way");
        }
        (in_the_freeze, after)
    };
    let refusal = Some(Err(vec![frozen.clone()]));
    let entry = Some(Ok(put(b"v").encode()));
    assert_eq!(next(&[]), (refusal, entry));
    let kept = next(&[RangeVariant::RefusedEntryKeepsRecord]);
    assert_eq!(kept, (None, None), "the client waits for nothing");
}

/// A leader that lags behind a merge leaves the generation out of the entry, which is refused then,
/// also where the client knew of the merge. The client goes again under the same number. By then the
/// leader has applied the merge, and the second entry has the generation.
#[test]
fn a_client_ahead_of_its_leader_goes_again_under_its_number() {
    let [live, _] = live_and_frozen();
    let merged = RangeDescriptor {
        generation: MERGE,
        since: MERGE,
        ..live
    };
    let next = |variants: &[RangeVariant]| {
        let (host, core) = refused(variants, MERGE, (&merged, ApplyEffect::Fenced));
        hears(&host, &core, (1, MERGE), put(b"v"))
    };
    assert_eq!(next(&[]), Some(Ok(named(MERGE, put(b"v")).encode())));
    let kept = next(&[RangeVariant::RefusedEntryKeepsRecord]);
    assert_eq!(kept, None, "the client waits for nothing");
}

/// A final refusal at the apply sends the client on under a new number, and the record of the old
/// one stands: a copy hears nothing, and is not told a second time that it may go on.
#[test]
fn a_refusal_that_ends_the_number_keeps_the_record() {
    let [live, _] = live_and_frozen();
    let merged = RangeDescriptor {
        generation: MERGE,
        since: MERGE,
        ..live.clone()
    };
    let split = RangeDescriptor {
        end: user_key(b"k2"),
        generation: live.generation + 1,
        ..live
    };
    for (own, generation, word) in [
        (merged, MERGE - 1, ApplyEffect::Fenced),
        (split, live.generation, ApplyEffect::OutOfSpan),
    ] {
        let (host, core) = refused(&[], generation, (&own, word));
        let copy = hears(&host, &core, (1, generation), put(b"v"));
        assert_eq!(copy, None, "{own:?}");
    }
}

/// The log had lost the first entry of a write, so the leader proposed it a second time, and a freeze
/// refused that one. The first can still commit, and its place stays in the record.
#[test]
fn a_refused_entry_takes_only_its_own_place_out_of_the_record() {
    let [live, frozen] = live_and_frozen();
    let (mut sim, host, mut core, _own) = led_host();
    let entry = asks(&host, &core, (1, live.generation), put(b"v")).expect("the leader takes it");
    let (index, term) = takes(&host, &mut core, entry.clone());
    let first = (index + 3, term);
    let replica = host.replica(live.range).expect("the replica");
    let mut places = Places::of(first);
    places.again((index, term), core.commit());
    lock(&replica).proposed.insert((1, 1), places);
    apply(&mut sim, &host, &frozen, (index, vec![entry]));
    let left = lock(&replica).proposed.get(&(1, 1)).cloned();
    assert_eq!(left, Some(Places::of(first)));
}
