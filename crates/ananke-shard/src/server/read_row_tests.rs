//! A row of reads at the real host: how many of them count against their bound, and a split that is
//! applied while the row goes on (SHARD.md §3 and §4). What the loop itself does between two reads is in `node/tests/reads.rs`, whose host
//! is a stand-in.
// D-279

use ananke_env::sim::{Sim, SimEnv, TraceRecord};
use ananke_raft::core::Variant;

use super::tests::{asked_of, client_addr, led_host};
use super::*;
use crate::node::NodeConfig;

/// How many reads the row has.
const READS: u64 = 12;

/// A node that leads one range alone, with the loop on it and the real host.
struct Leader {
    sim: Sim,
    env: SimEnv,
    local: Queue<Local>,
    store: Arc<RaftStore<SimEnv>>,
    own: RangeDescriptor,
}

impl Leader {
    /// The value of `k71` lies on the disk, which takes 2 ms from now on for whatever it is asked.
    fn new(variants: RangeVariants, cores: Variants) -> Self {
        let ms = Duration::from_millis;
        let (mut sim, mut host, core, own) = led_host();
        host.range_variants = variants;
        let env = host.env.clone();
        let (stores, whole) = (host.stores.clone(), own.clone());
        env.clone().spawn("store", {
            let env = env.clone();
            async move {
                let prefix = KeyPrefix::group(whole.range.get());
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
                    votes_again: false,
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
        let mut on_it = Cores::new(NodeVariants::correct());
        on_it.insert(own.range, core);
        let config = NodeConfig {
            id: ServerId(1),
            tick: ms(10),
            variants: NodeVariants::correct(),
            cores,
            ranges: variants,
        };
        let mut node = Node::new(env.clone(), config, on_it, Outbox::new(), host);
        env.clone().spawn("raft", {
            let local = local.clone();
            async move {
                let ended = node.raft(&Inbox::new(1 << 20), &local).await;
                ended.expect("no disk fails");
            }
        });
        sim.run_for(ms(5));
        sim.set_disk_delay(env.node(), ms(2), ms(2));
        Self {
            sim,
            env,
            local,
            store,
            own,
        }
    }

    /// A client's write as request 0, and behind it `reads` reads of `k71`, from request 1 on.
    /// With `applied` the test says in front of the reads that the write is applied, for this host
    /// has no `apply` task. So the reads wait for the write's persist alone.
    fn asks(&self, reads: u64, applied: bool) {
        for seq in 0..=reads {
            let command = if seq == 0 {
                Command::Put {
                    key: Bytes::from_static(b"k1"),
                    value: Bytes::from_static(b"v"),
                }
            } else {
                Command::Get {
                    key: Bytes::from_static(b"k71"),
                }
            };
            self.local.push(Local::Request {
                range: self.own.range,
                from: client_addr(),
                request: Request {
                    client: 1,
                    seq,
                    command,
                },
            });
            if seq == 0 && applied {
                self.write_is_applied();
            }
        }
    }

    fn write_is_applied(&self) {
        self.local.push(Local::Applied {
            range: self.own.range,
            index: 2,
        });
    }

    /// What the client was answered, by the number of the request, in the order of the answers.
    fn answers(&self) -> Vec<(u64, Reply)> {
        let answer = |record: &TraceRecord| match &record.event {
            TraceEvent::MessageSent { to, payload, .. } if *to == client_addr() => {
                let answer = RangedResponse::decode(payload.bytes().clone());
                let answer = answer.expect("the answer decodes").response;
                Some((answer.seq, answer.reply))
            }
            _ => None,
        };
        self.sim.trace().iter().filter_map(answer).collect()
    }
}

/// What each read of a row was answered, in the order of the answers. The reads ask for one key,
/// and wait until a write before them is applied, so that one event confirms them all. The disk
/// takes 2 ms for whatever it is asked, and the value lies there. 6 ms after that event the
/// range's store takes what the apply of a split writes to it: a descriptor that ends in front of
/// the key.
fn row_with_a_split(variants: RangeVariants) -> Vec<(u64, Reply)> {
    let ms = Duration::from_millis;
    let mut leader = Leader::new(variants, Variants::correct());
    leader.asks(READS, false);
    // The write is in the log by then.
    leader.sim.run_for(ms(20));
    leader.write_is_applied();
    let (env, store, own) = (leader.env.clone(), leader.store.clone(), leader.own.clone());
    env.clone().spawn("split", async move {
        env.clock().sleep(ms(6)).await;
        let prefix = KeyPrefix::group(own.range.get());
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
    leader.sim.run_for(ms(300));
    leader.answers()
}

/// Reads that come while a write of their range is on its way to the disk are stepped in one event
/// when it is there, and each stays registered until its turn. However many they are, the server
/// does not take itself for failed: a read that is confirmed does not count against
/// `READS_OUTSTANDING`, which is 38. So the most that count at once are those of the loop as it was
/// (`ReadsBeforeADueTick`), which serves each before it registers the next one.
// D-279: a confirmed read that waits for its turn does not count against the bound. D-076.
#[test]
fn reads_that_wait_for_their_turn_do_not_count_against_the_bound() {
    for reads in [12, 38, 39, 60] {
        for cores in [Variants::correct(), Variant::ReadsBeforeADueTick.into()] {
            let mut leader = Leader::new(RangeVariants::correct(), cores);
            leader.asks(reads, true);
            leader.sim.run_for(Duration::from_millis(1500));
            // One event more: the host says of its registrations then that none is left.
            leader.write_is_applied();
            leader.sim.run_for(Duration::from_millis(5));
            let answered: Vec<u64> = leader.answers().iter().map(|(seq, _)| *seq).collect();
            assert_eq!(answered, (1..=reads).collect::<Vec<_>>(), "each once");
            let mut most = 0;
            for record in leader.sim.trace() {
                match record.event {
                    TraceEvent::RaftServerFailed { reason, .. } => {
                        panic!("{reads} reads, {cores:?}: {reason}")
                    }
                    TraceEvent::RaftReadsOutstanding { outstanding, .. } => {
                        most = outstanding.max(most);
                    }
                    _ => {}
                }
            }
            assert_eq!(most, 1, "{reads} reads, {cores:?}: so many counted at once");
        }
    }
}

/// A node takes no more reads of a range than its setting allows to wait. The client of the next one
/// hears at once that it may ask again, and the core hears nothing of that read. Once one of those
/// that wait is gone, or is confirmed and waits for its turn alone, the next read is taken. The node
/// never takes itself for failed.
///
/// `ReadsWaitWithoutABound`, the node before D-295, takes each read and tells nobody anything, and
/// says for each that it has failed.
// D-289, D-295
#[test]
fn a_read_above_the_nodes_setting_is_refused_and_the_node_goes_on() {
    for bounded in [true, false] {
        let (sim, mut host, core, own) = led_host();
        host.reads_outstanding = 3;
        if !bounded {
            host.node = NodeVariants::of(&[NodeVariant::ReadsWaitWithoutABound]);
        }
        let ask = |seq| {
            let key = Bytes::from_static(b"k1");
            asked_of(&host, &core, own.range, seq, Command::Get { key })
        };
        let taken = (true, None);
        let refused = (false, Some(Reply::NotLeader { leader: None }));
        let above = if bounded { &refused } else { &taken };
        for seq in 0..3 {
            assert_eq!(ask(seq), taken, "read {seq}, {bounded}");
        }
        for seq in 3..5 {
            assert_eq!(&ask(seq), above, "read {seq}, {bounded}");
        }
        let replica = host.replica(own.range).expect("it leads the range");
        // The id is the read's place among those that were taken.
        lock(&replica).reads.remove(0).expect("it waits");
        assert_eq!(ask(5), taken, "one is gone, {bounded}");
        assert_eq!(&ask(6), above, "as many wait as before, {bounded}");
        lock(&replica).reads.confirm(1);
        assert_eq!(ask(7), taken, "one is confirmed, {bounded}");
        let mut told = (0, 0);
        let mut most = 0;
        for record in sim.trace() {
            match &record.event {
                TraceEvent::RaftServerFailed { reason, .. } => {
                    assert!(reason.contains("registered reads, over the 3"), "{reason}");
                    told.0 += 1;
                }
                TraceEvent::RaftReadsFull { range, waiting, .. } => {
                    assert_eq!((*range, *waiting), (own.range.get(), 3));
                    told.1 += 1;
                }
                TraceEvent::RaftReadsOutstanding { outstanding, .. } => most = *outstanding,
                _ => {}
            }
        }
        // Before D-295 five of the eight came to a node that had three already. Now three were
        // refused, and no more than three waited at any time.
        let expected = if bounded { ((0, 3), 3) } else { ((5, 0), 6) };
        assert_eq!((told, most), expected, "{bounded}");
    }
}

/// An install takes the place of a core that leads: its replica has won an office while the last chunk
/// of an older leader's stream was being written. The reads that this core had not confirmed are
/// refused then, each client once, as at the end of an office. When the replica leads again, it takes
/// as many reads as its setting allows.
///
/// `ReadsOutliveTheirCore`, the node before D-295, tells nobody and keeps them registered. Nothing takes
/// them back any more, so with as many as its setting allows it refuses every read of the range for good.
///
/// A core that does not lead holds no read. What is registered beside one was left behind before, and an
/// install in its place takes none of it back, so that its number still names the fault.
// D-295
#[test]
fn an_install_over_a_core_that_leads_gives_its_reads_up() {
    for given_up in [true, false] {
        let (_sim, mut host, core, own) = led_host();
        host.reads_outstanding = 3;
        if !given_up {
            host.node = NodeVariants::of(&[NodeVariant::ReadsOutliveTheirCore]);
        }
        let ask = |seq| {
            let key = Bytes::from_static(b"k1");
            asked_of(&host, &core, own.range, seq, Command::Get { key })
        };
        let taken = (true, None);
        for seq in 0..3 {
            assert_eq!(ask(seq), taken, "read {seq}, {given_up}");
        }
        let switched = |last_index| SnapAnswer::Switched {
            range: own.range,
            at: Identity {
                term: 2,
                last_index,
                last_term: 2,
                take: 0,
            },
            config: Box::new(Configuration::of(&host.initial)),
            descriptor: Some(Box::new(own.clone())),
            before: Some(Box::new(own.clone())),
            decided: host.env.decision(),
        };
        let work = host.local_core(&Local::Snapshot(switched(30)), &core);
        let CoreWork::Restore(installed) = work else {
            panic!("an install puts a core of its own there, {given_up}");
        };
        assert_eq!(installed.role(), Role::Follower, "{given_up}");
        let mut told = Vec::new();
        while let Some((to, bytes)) = host.answers.remove_first(|_| true) {
            let answer = RangedResponse::decode(bytes).expect("the answer decodes");
            assert_eq!((to, answer.range), (client_addr(), own.range));
            told.push((answer.response.seq, answer.response.reply));
        }
        let refused = Reply::NotLeader { leader: None };
        let expected: Vec<_> = (0..3).map(|seq| (seq, refused.clone())).collect();
        let expected = if given_up { expected } else { Vec::new() };
        assert_eq!(told, expected, "{given_up}");
        // The core that led stands here for the replica's next office.
        for seq in 3..6 {
            let next = if given_up {
                taken.clone()
            } else {
                (false, Some(refused.clone()))
            };
            assert_eq!(ask(seq), next, "read {seq}, {given_up}");
        }
        let above = (false, Some(refused));
        assert_eq!(ask(6), above, "one above the setting, {given_up}");
        // The next install finds a core that follows, with three reads beside it.
        let work = host.local_core(&Local::Snapshot(switched(40)), &installed);
        assert!(matches!(work, CoreWork::Restore(_)), "{given_up}");
        let answer = host.answers.remove_first(|_| true);
        assert!(answer.is_none(), "a follower's install, {given_up}");
        let replica = host.replica(own.range).expect("it holds the range");
        assert_eq!(lock(&replica).reads.unconfirmed(), 3, "{given_up}");
    }
}

/// A confirmed read that stays registered after its turn counts against no bound, and nothing takes
/// it back. So the host looks for one whenever the loop takes an event behind a row, and fails its
/// node if there is one. It names no read that was served, and none that is not confirmed yet.
// D-279: the bound does not count a confirmed read, and this sees the one that is left behind.
#[test]
fn a_confirmed_read_that_outlasts_its_turn_fails_the_node() {
    let (sim, host, _, own) = led_host();
    let replica = host.replica(own.range).expect("it leads the range");
    let [served, left, waits] = [0, 1, 2].map(|seq| {
        let command = Command::Get {
            key: Bytes::from_static(b"k1"),
        };
        let request = Request {
            client: 1,
            seq,
            command,
        };
        lock(&replica).register_read(client_addr(), request, None)
    });
    let failed = || {
        let reason = |record: &TraceRecord| match &record.event {
            TraceEvent::RaftServerFailed { reason, .. } => Some(reason.clone()),
            _ => None,
        };
        sim.trace().iter().filter_map(reason).collect::<Vec<_>>()
    };
    host.read_confirmed(own.range, served);
    host.read_confirmed(own.range, left);
    assert!(lock(&replica).reads.remove(served).is_some(), "served");
    host.row_of_reads_ended();
    let reason = "range 2 holds 1 registered reads that are confirmed and have had their turn: \
                  nothing takes them back any more";
    assert_eq!(failed(), [reason]);
    assert!(lock(&replica).reads.remove(left).is_some(), "taken back");
    host.read_confirmed(own.range, waits);
    assert!(lock(&replica).reads.remove(waits).is_some(), "served");
    host.row_of_reads_ended();
    assert_eq!(failed(), [reason], "nothing is left behind the second row");
}

/// What counts is exact however a read ends: served or given up at its turn, or taken back by a
/// change of the range, confirmed or not (D-166).
// D-279
#[test]
fn a_read_counts_until_it_is_confirmed_and_never_again() {
    let mut replica = Replica::new();
    let ids = [None, Some(ServerId(3)), None, Some(ServerId(3))].map(|asker| {
        let command = Command::Get {
            key: Bytes::from_static(b"k1"),
        };
        let request = Request {
            client: 1,
            seq: 1,
            command,
        };
        replica.register_read(client_addr(), request, asker)
    });
    assert_eq!(replica.reads_held(), (4, Some(4)));
    replica.reads.confirm(ids[0]);
    replica.reads.confirm(ids[1]);
    assert_eq!(replica.reads_held(), (2, None));
    assert_eq!(replica.take_collection_reads().len(), 2, "a change");
    assert_eq!(replica.reads_held(), (1, None));
    // The core knows nothing of that, and confirms the other one that was taken back.
    replica.reads.confirm(ids[3]);
    assert_eq!(replica.reads_held(), (1, None));
    assert!(replica.reads.remove(ids[0]).is_some(), "it is served");
    assert_eq!(replica.reads_held(), (1, None));
    assert!(replica.reads.remove(ids[2]).is_some(), "it is given up");
    assert_eq!(replica.reads_held(), (0, None));
    assert!(replica.reads.is_empty());
}

/// Each read looks the split up when its turn comes, at the version that its value is of. So the
/// reads before the split get their value, and each one after it is told that the range does not
/// have the key any more. The pair: `ReadCheckAtReceiptOnly` is the host that asks only as a
/// request comes. It answers those reads from the half that the range has given away.
// D-279: a read is checked again when its turn comes. D-097: the read check.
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
