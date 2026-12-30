//! A follower that is sent entries as fast as its disk takes them, and the bound on its log
//! (RAFT.md §1, SHARD.md §4, D-301).
//!
//! One range of this node follows. The mock host is its leader: as many appends as a leader keeps
//! on their way are out from the start, and the next one comes in as an answer leaves. So whenever
//! a persist ends, all the others are held, and the core persists again at once. The `apply` task of
//! this host takes no time, and its words come in the order in which it says them.

use super::*;

/// How many entries the log may hold before it is cut.
const THRESHOLD: Index = 32;
/// How long a persist takes, and how long the stream lasts.
const WRITE: Duration = Duration::from_millis(2);
const LASTS: Duration = Duration::from_millis(1_600);

/// What the `apply` task of this node says, all of it about [`R1`].
#[derive(Clone, Copy, Debug)]
enum Own {
    Applied(Index),
    /// The record at this index is on the disk.
    Recorded(Index),
}

/// The node's host, and the leader of its range.
struct Leader {
    env: SimEnv,
    applied: Mutex<Index>,
    /// The last entry that is on its way to the node.
    sent: Mutex<Index>,
    /// How many persists have ended.
    persists: Arc<Mutex<u32>>,
    inbox: Inbox,
    local: Queue<Own>,
}

impl Leader {
    /// Sends the next entry, which is committed.
    fn sends(&self) {
        let mut sent = self.sent.lock().expect("what is sent");
        *sent += 1;
        let entry = on_the_wire(&self.env, &committing(*sent));
        assert!(self.inbox.admit(entry).is_admitted());
    }
}

impl Host for Leader {
    type Local = Own;

    fn local_range(&self, _own: &Own) -> RangeId {
        R1
    }

    fn local_records(&self, own: &Own) -> bool {
        matches!(own, Own::Recorded(_))
    }

    fn local_input(&self, own: Own, _core: &Raft) -> Option<Input> {
        Some(match own {
            Own::Applied(index) => Input::Applied(index),
            Own::Recorded(index) => Input::SnapshotRecorded { index, term: 1 },
        })
    }

    fn local_stepped(&self, _range: RangeId, _core: &Raft, _decided: Decision) {}

    fn persist(&self, _range: RangeId, _persist: Persist) -> BoxedPersist {
        let (env, persists) = (self.env.clone(), self.persists.clone());
        Box::pin(async move {
            env.clock().sleep(WRITE).await;
            *persists.lock().expect("the count") += 1;
            Ok(())
        })
    }

    fn stamp(&self, _range: RangeId, _message: &mut Message) {}

    fn ship(&self, _to: ServerId, frame: Bytes) -> Boxed<'_, bool> {
        for tagged in decode(&frame).expect("the node's own frame").messages {
            if let Message::AppendEntriesResponse { success, .. } = tagged.frame.message {
                assert!(success, "the node has every entry before this one");
                self.sends();
            }
        }
        Box::pin(async { true })
    }

    fn unrouted(&self, _to: ServerId) -> bool {
        false
    }

    fn send_back(&self, _sender: SocketAddr, _frame: Bytes) -> Boxed<'_, ()> {
        Box::pin(async {})
    }

    fn read_ready(&self, _: RangeId, _: u64, _: Index, _: bool) -> Boxed<'_, io::Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn read_dropped(&self, _range: RangeId, _id: u64) -> Boxed<'_, ()> {
        Box::pin(async {})
    }

    fn rejected(&self, _: RangeId, _: Option<ServerId>, _: bool) -> Boxed<'_, io::Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn apply(&self, job: ApplyJob) {
        let mut applied = self.applied.lock().expect("what is applied");
        match job.work {
            ApplyWork::Entries(entries) => {
                for entry in entries {
                    *applied = entry.index;
                    self.local.push(Own::Applied(entry.index));
                }
            }
            ApplyWork::Record => self.local.push(Own::Recorded(*applied)),
            _ => panic!("a follower asks for nothing else"),
        }
    }

    fn snapshot(&self, _range: RangeId, action: SnapshotAction) {
        panic!("a follower asks its host for no {action:?}");
    }

    fn failed(&self, reason: String) {
        panic!("the node failed: {reason}");
    }
}

/// What a run shows: the longest that the log was, how often it was cut, its last entry, and how
/// many persists ended.
#[derive(Debug)]
struct Ran {
    longest: Index,
    cuts: usize,
    last: Index,
    persists: u32,
}

/// Runs the stream with these mistakes of the core.
fn run(seed: u64, raft: Variants) -> Ran {
    let mut sim = Sim::new(SimConfig::new(seed));
    let id = sim.add_node();
    let env = sim.env(id);
    let config = RaftConfig {
        range: R1.get(),
        copies_on_demand: true,
        snapshot_threshold: THRESHOLD,
        variants: raft,
        ..RaftConfig::default()
    };
    let (inbox, local) = (Inbox::new(1 << 20), Queue::new());
    let host = Leader {
        env: env.clone(),
        applied: Mutex::default(),
        sent: Mutex::default(),
        persists: Arc::default(),
        inbox: inbox.clone(),
        local: local.clone(),
    };
    for _ in 0..config.max_inflight {
        host.sends();
    }
    let persists = host.persists.clone();
    let mut cores = Cores::new(NodeVariants::correct());
    cores.insert(R1, core_with(R1, config));
    let node = NodeConfig {
        id: ME,
        tick: TICK,
        variants: NodeVariants::correct(),
        cores: raft,
        ranges: RangeVariants::correct(),
    };
    let mut node = Node::new(env.clone(), node, cores, Outbox::new(), host);
    env.spawn("raft", async move {
        let _ = node.raft(&inbox, &local).await;
    });
    sim.run_for(LASTS);
    let (mut start, mut ran) = (
        0,
        Ran {
            longest: 0,
            cuts: 0,
            last: 0,
            persists: *persists.lock().expect("the count"),
        },
    );
    for record in sim.trace() {
        match record.event {
            TraceEvent::RaftAppend { index, .. } => ran.last = index,
            TraceEvent::RaftCompacted { through, .. } => {
                start = through;
                ran.cuts += 1;
            }
            _ => continue,
        }
        ran.longest = ran.longest.max(ran.last - start);
    }
    ran
}

/// A log is cut soon after it has outgrown its bound, however long the stream lasts. The tick that
/// finds it too long is held behind the appends that came before it, and the word that the record is
/// on the disk waits for the one persist that is out. So the log holds at most what its bound
/// allows, what comes in within a tick, those appends, the one of that persist, and the one that
/// went over the bound.
#[test]
fn a_follower_whose_stream_never_pauses_cuts_its_log() {
    let in_a_tick = Index::try_from(TICK.as_millis() / WRITE.as_millis()).expect("small");
    let held = Index::try_from(RaftConfig::default().max_inflight).expect("small");
    let bound = THRESHOLD + in_a_tick + held + 2;
    for seed in 0..20 {
        let ran = run(seed, Variants::correct());
        println!("seed {seed}: {ran:?}, and {bound} is the bound");
        // The disk had something to write at every moment, or this shows nothing.
        let most = u32::try_from(LASTS.as_millis() / WRITE.as_millis()).expect("small");
        assert!(ran.persists + 1 >= most, "seed {seed}: {ran:?}");
        assert!(ran.last > 10 * THRESHOLD, "seed {seed}: {ran:?}");
        assert!(ran.longest <= bound, "seed {seed}: {ran:?}");
        // And the run reaches what it is about: a follower that never cuts holds all of it.
        let never = run(seed, Variant::FollowerNeverCompacts.into());
        assert_eq!((never.cuts, never.longest), (0, never.last), "seed {seed}");
    }
}
