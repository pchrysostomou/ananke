//! A row of reads at the real host, and a split that is applied while the row goes on (SHARD.md
//! §3 and §4). What the loop itself does between two reads is in `node/tests/reads.rs`, whose host
//! is a stand-in.
// D-267

use ananke_env::sim::TraceRecord;

use super::tests::{client_addr, led_host};
use super::*;
use crate::node::NodeConfig;

/// How many reads the row has.
const READS: u64 = 12;

/// What each read of a row was answered, in the order of the answers. The reads ask for one key,
/// and wait until a write before them is applied, so that one event confirms them all. The disk
/// takes 2 ms for whatever it is asked, and the value lies there. 6 ms after that event the
/// range's store takes what the apply of a split writes to it: a descriptor that ends in front of
/// the key.
fn row_with_a_split(variants: RangeVariants) -> Vec<(u64, Reply)> {
    let ms = Duration::from_millis;
    let (mut sim, mut host, core, own) = led_host();
    host.range_variants = variants;
    let env = host.env.clone();
    let prefix = KeyPrefix::group(own.range.get());
    let (stores, whole) = (host.stores.clone(), own.clone());
    env.clone().spawn("store", {
        let (env, prefix) = (env.clone(), prefix.clone());
        async move {
            let mut config = EngineConfig::new(PathBuf::from("/row"));
            (config.memtable_bytes, config.segment_bytes) = (4096, 4096);
            let opened = RaftStore::open_dir(env, config, prefix.clone()).await;
            let (store, _) = opened.expect("the store opens");
            let elected = Persist {
                term: 1,
                vote: Some(ServerId(1)),
                truncate_from: None,
                append: vec![Entry {
                    term: 1,
                    index: 1,
                    payload: Payload::Noop,
                }],
                config: None,
                compact_to: None,
                settled: false,
            };
            store.persist(&elected).await.expect("its first entry");
            for index in 1..=16 {
                let mut batch = WriteBatch::new();
                batch.put(prefix.descriptor_key(), whole.encode());
                let key = Bytes::from(format!("k7{index}"));
                batch.put(user_key(&key), Bytes::from(vec![b'v'; 600]));
                let written = store.engine().write(batch, true).await;
                written.expect("a value");
            }
            lock(&stores).insert(whole.range, Arc::new(store));
        }
    });
    sim.run_for(ms(20));
    let store = lock(&host.stores)[&own.range].clone();
    let local = host.local.clone();
    let mut cores = Cores::new(NodeVariants::correct());
    cores.insert(own.range, core);
    let config = NodeConfig {
        id: ServerId(1),
        tick: ms(10),
        variants: NodeVariants::correct(),
        cores: Variants::correct(),
        ranges: variants,
    };
    let mut node = Node::new(env.clone(), config, cores, Outbox::new(), host);
    env.clone().spawn("raft", {
        let local = local.clone();
        async move {
            let ended = node.raft(&Inbox::new(1 << 20), &local).await;
            ended.expect("no disk fails");
        }
    });
    sim.run_for(ms(5));
    sim.set_disk_delay(env.node(), ms(2), ms(2));
    let key = Bytes::from_static(b"k71");
    for seq in 0..=READS {
        let command = if seq == 0 {
            Command::Put {
                key: Bytes::from_static(b"k1"),
                value: Bytes::from_static(b"v"),
            }
        } else {
            Command::Get { key: key.clone() }
        };
        local.push(Local::Request {
            range: own.range,
            from: client_addr(),
            request: Request {
                client: 1,
                seq,
                command,
            },
        });
    }
    // The write is in the log by then, and this host has no `apply` task: the test says that it is
    // applied.
    sim.run_for(ms(20));
    local.push(Local::Applied {
        range: own.range,
        index: 2,
    });
    env.clone().spawn("split", async move {
        env.clock().sleep(ms(6)).await;
        let left = RangeDescriptor {
            end: user_key(b"k5"),
            generation: own.generation + 1,
            ..own
        };
        let mut batch = WriteBatch::new();
        batch.put(prefix.descriptor_key(), left.encode());
        let written = store.engine().write(batch, true).await;
        written.expect("the split");
    });
    sim.run_for(ms(300));
    let answer = |record: &TraceRecord| match &record.event {
        TraceEvent::MessageSent { to, payload, .. } if *to == client_addr() => {
            let answer = RangedResponse::decode(payload.bytes().clone());
            let answer = answer.expect("the answer decodes").response;
            Some((answer.seq, answer.reply))
        }
        _ => None,
    };
    sim.trace().iter().filter_map(answer).collect()
}

/// Each read looks the split up when its turn comes, at the version that its value is of. So the
/// reads before the split get their value, and each one after it is told that the range does not
/// have the key any more. The pair: `ReadCheckAtReceiptOnly` is the host that asks only as a
/// request comes. It answers those reads from the half that the range has given away.
// D-267: a read is checked again when its turn comes. D-097: the read check.
#[test]
fn a_read_whose_turn_comes_after_a_split_is_sent_to_the_other_half() {
    let is_value = |reply: &Reply| matches!(reply, Reply::Outcome(Outcome::Value(Some(_))));
    let answered = row_with_a_split(RangeVariants::correct());
    let order: Vec<u64> = answered.iter().map(|&(seq, _)| seq).collect();
    assert_eq!(
        order,
        (1..=READS).collect::<Vec<_>>(),
        "in order, each once"
    );
    let before = answered.iter().take_while(|(_, reply)| is_value(reply));
    let before = before.count();
    println!("{before} of {READS} reads went before the split");
    assert!(before > 0 && before < answered.len(), "the split is within");
    for (seq, reply) in &answered[before..] {
        assert!(
            matches!(reply, Reply::RangeMismatch { .. }),
            "read {seq} after the split: {reply:?}"
        );
    }
    let unseen = row_with_a_split(RangeVariants::of(&[RangeVariant::ReadCheckAtReceiptOnly]));
    let served = unseen.iter().filter(|(_, reply)| is_value(reply)).count();
    assert_eq!(served, answered.len(), "the split goes unseen");
}
