//! The fence of a merge in the server (SHARD.md §3). A write from before the last merge that gave
//! its range keys is refused when it is received, and again when its entry applies.
// D-NNN

use ananke_env::sim::{Sim, SimConfig, SimEnv};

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
/// its core, or the descriptors of its refusal.
fn asks(
    host: &ServerHost<SimEnv>,
    core: &Raft,
    (seq, generation): (u64, u64),
    command: Command,
) -> Result<Bytes, Vec<RangeDescriptor>> {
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
        (Some(Input::Propose(entry)), None) => Ok(entry),
        (None, Some((to, bytes))) => {
            assert_eq!(to, from);
            let answer = RangedResponse::decode(bytes).expect("the answer decodes");
            let Reply::RangeMismatch { descriptors } = answer.response.reply else {
                panic!("not a refusal: {:?}", answer.response.reply);
            };
            let read = |bytes| RangeDescriptor::decode(bytes).expect("a descriptor");
            Err(descriptors.into_iter().map(read).collect())
        }
        _ => panic!("an entry or a refusal, and not both"),
    }
}

/// What a replica whose descriptor is `own` makes of `entries`: the effect of each in the trace, and
/// the value of the key behind them.
fn applies(
    own: &RangeDescriptor,
    variants: &[RangeVariant],
    entries: Vec<Bytes>,
) -> (Vec<ApplyEffect>, Option<Bytes>) {
    let mut sim = Sim::new(SimConfig::new(11));
    let node = sim.add_node();
    let env: SimEnv = sim.env(node);
    let out: Arc<Mutex<Option<Option<Bytes>>>> = Arc::default();
    env.clone().spawn("test", {
        let (env, out, own) = (env.clone(), out.clone(), own.clone());
        let range_variants = RangeVariants::of(variants);
        async move {
            let range = own.range;
            let prefix = KeyPrefix::group(range.get());
            let config = EngineConfig::new(PathBuf::from("/n1"));
            let (store, _) = RaftStore::open_dir(env.clone(), config, prefix.clone())
                .await
                .expect("the store opens");
            let store = Arc::new(store);
            let mut batch = WriteBatch::new();
            batch.put(prefix.descriptor_key(), own.encode());
            store.apply(1, batch).await.expect("an apply");
            let sock = env
                .net()
                .bind(SocketAddr::from(([10, 0, 0, 1], 7000)))
                .await
                .expect("a bind");
            let before = Applied {
                index: 1,
                term: 1,
                config: Configuration::of(&own.voters),
            };
            let applier = ServerApplier {
                failed_merges: Mutex::default(),
                env: env.clone(),
                id: ServerId(1),
                sock: Arc::new(sock),
                stores: Arc::new(Mutex::new([(range, store.clone())].into())),
                replicas: Arc::default(),
                local: Queue::new(),
                snaps: Queue::new(),
                engine_dir: PathBuf::from("/n1"),
                node_variants: NodeVariants::correct(),
                range_variants,
                cores: Variants::default(),
                descriptors: Arc::new(Mutex::new([(range, own)].into())),
                applied: Arc::new(Mutex::new([(range, before)].into())),
                id_block: 8,
                raft: RaftConfig::default(),
                switching: Arc::default(),
                marks: Marks::default(),
                configured: Arc::default(),
            };
            let entries = (2..)
                .zip(entries)
                .map(|(index, bytes)| Entry {
                    term: 1,
                    index,
                    payload: Payload::Command(bytes),
                })
                .collect();
            let work = ApplyWork::Entries(entries);
            applier.run(ApplyJob { range, work }).await;
            let value = store.engine().get(&user_key(KEY)).await.expect("a read");
            *lock(&out) = Some(value);
        }
    });
    sim.run_for(Duration::from_secs(2));
    let effects = sim
        .trace()
        .into_iter()
        .filter_map(|record| match record.event {
            TraceEvent::RaftApply { effect, .. } => Some(effect),
            _ => None,
        })
        .collect();
    let value = lock(&out).take().expect("the task comes to its end");
    (effects, value)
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
