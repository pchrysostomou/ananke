//! A row of reads and the ticks that fall due while it goes on (D-279, #380).
//!
//! One range with three voters, which this node leads. The two peers are real cores that the
//! mock host steps as a frame leaves, so that the office, its lease and its check quorum are the
//! core's own. A read takes as long as the test says.

use ananke_env::Instant;

use super::*;

/// How many ticks a run has before its row begins: enough for the election, for the first entry,
/// and for the 400 ms in which a leader watches its followers' clocks before a lease counts on
/// them ([`RaftConfig::guard_window_nanos`]). So the reads are confirmed as they are stepped.
const LED: u32 = 120;

/// What the host was asked to do, with the time at which it was.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Did {
    /// A tick was stepped into every core.
    Tick,
    /// The serving of this read began.
    Served(u64),
    /// This read was given up.
    Dropped(u64),
}

/// The node's own inputs, all for [`R1`].
#[derive(Clone, Copy, Debug)]
enum Own {
    Read(u64),
    Write,
    Applied(Index),
    /// The range is held from here on, since another task takes it away.
    Leaves,
}

struct Reader {
    env: SimEnv,
    did: Arc<Mutex<Vec<(Did, Instant)>>>,
    /// How long a read takes.
    read: Duration,
    /// How long a persist takes once the row has begun. Before that it takes no time.
    write: Duration,
    /// When the row begins, and whether no answer comes from the peers from then on.
    row: Instant,
    deaf: bool,
    peers: Mutex<BTreeMap<ServerId, Raft>>,
    inbox: Inbox,
    local: Queue<Own>,
}

impl Reader {
    fn note(&self, did: Did) {
        let now = self.env.clock().now();
        self.did.lock().expect("the log").push((did, now));
    }

    fn in_the_row(&self) -> bool {
        self.env.clock().now() >= self.row
    }
}

impl Host for Reader {
    type Local = Own;

    fn ticked(&self, _cores: &Cores) {
        self.note(Did::Tick);
    }

    fn local_range(&self, _own: &Own) -> RangeId {
        R1
    }

    fn local_core(&self, own: &Own, _core: &Raft) -> CoreWork {
        match own {
            Own::Leaves => CoreWork::Hold(HeldFor::Removal),
            _ => CoreWork::Step,
        }
    }

    fn local_input(&self, own: Own, _core: &Raft) -> Option<Input> {
        match own {
            Own::Read(id) => Some(Input::Read {
                id,
                now: now_nanos(&self.env),
                by_lease: true,
            }),
            Own::Write => Some(Input::Propose(Bytes::from_static(b"own"))),
            Own::Applied(index) => Some(Input::Applied(index)),
            Own::Leaves => None,
        }
    }

    fn local_stepped(&self, _range: RangeId, _core: &Raft, _decided: Decision) {}

    fn persist(&self, _range: RangeId, _persist: Persist) -> BoxedPersist {
        let env = self.env.clone();
        let takes = if self.in_the_row() {
            self.write
        } else {
            Duration::ZERO
        };
        Box::pin(async move {
            if !takes.is_zero() {
                env.clock().sleep(takes).await;
            }
            Ok(())
        })
    }

    fn stamp(&self, _range: RangeId, message: &mut Message) {
        if let Message::AppendEntries { sent, .. } = message {
            *sent = now_nanos(&self.env);
        }
    }

    fn ship(&self, to: ServerId, frame: Bytes) -> Boxed<'_, bool> {
        let mut peers = self.peers.lock().expect("the peers");
        let peer = peers.get_mut(&to).expect("one of the two peers");
        for tagged in decode(&frame).expect("the node's own frame").messages {
            let input = Input::Message {
                from: ME,
                message: tagged.frame.message,
                now: now_nanos(&self.env),
            };
            for output in peer.step(input) {
                if let Output::Send { mut message, .. } = output
                    && !(self.deaf && self.in_the_row())
                {
                    // What a server stamps on its answers, or no lease counts on them.
                    if let Message::AppendEntriesResponse {
                        local, incarnation, ..
                    } = &mut message
                    {
                        (*local, *incarnation) = (now_nanos(&self.env), 1);
                    }
                    let answer = Received {
                        from: to,
                        sender: address(to),
                        ..arrival(R1, message)
                    };
                    let answer = on_the_wire(&self.env, &answer);
                    assert!(self.inbox.admit(answer).is_admitted());
                }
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

    fn read_ready(&self, _: RangeId, id: u64, _: Index, _: bool) -> Boxed<'_, io::Result<()>> {
        self.note(Did::Served(id));
        Box::pin(async move {
            self.env.clock().sleep(self.read).await;
            Ok(())
        })
    }

    fn read_dropped(&self, _range: RangeId, id: u64) -> Boxed<'_, ()> {
        self.note(Did::Dropped(id));
        Box::pin(async {})
    }

    fn rejected(&self, _: RangeId, _: Option<ServerId>, _: bool) -> Boxed<'_, io::Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn apply(&self, job: ApplyJob) {
        if let ApplyWork::Entries(entries) = job.work
            && let Some(last) = entries.last()
        {
            self.local.push(Own::Applied(last.index));
        }
    }

    fn snapshot(&self, _range: RangeId, _action: SnapshotAction) {}

    fn failed(&self, reason: String) {
        panic!("the node failed: {reason}");
    }
}

/// One row of reads and what surrounds it.
#[derive(Clone, Copy)]
struct Row {
    /// How many reads come at once.
    reads: u64,
    /// How long each takes.
    read: Duration,
    /// Whether one event confirms them all: they wait behind a write that is on its way to the
    /// disk, and the range steps them together once it is there. Else each is an event of its own.
    at_once: bool,
    /// Whether the peers fall silent as the row begins.
    deaf: bool,
    /// Whether the range is held behind the reads, to be removed.
    removed: bool,
}

/// What a run of a row shows.
struct Ran {
    /// What the host did from the beginning of the row on.
    did: Vec<(Did, Instant)>,
    /// How many ticks the node had stepped before.
    ticks_before: u64,
    /// When the node's office ended, if it did.
    deposed: Option<Instant>,
}

impl Ran {
    /// The reads that were served, each with its time and the ticks that the node had stepped
    /// before it, from the start on.
    fn served(&self) -> Vec<(u64, Instant, u64)> {
        let (mut ticks, mut served) = (self.ticks_before, Vec::new());
        for &(did, at) in &self.did {
            match did {
                Did::Tick => ticks += 1,
                Did::Served(id) => served.push((id, at, ticks)),
                Did::Dropped(_) => {}
            }
        }
        served
    }

    fn dropped(&self) -> Vec<(u64, Instant)> {
        let dropped = |&(did, at): &(Did, Instant)| match did {
            Did::Dropped(id) => Some((id, at)),
            _ => None,
        };
        self.did.iter().filter_map(dropped).collect()
    }

    /// How many reads began while a tick that was due had not been stepped.
    fn before_a_due_tick(&self) -> usize {
        let owed = |&&(_, at, ticks): &&(u64, Instant, u64)| ticks < due_by(at);
        self.served().iter().filter(owed).count()
    }
}

/// How many ticks are due by `at`, of a node that started with the run.
fn due_by(at: Instant) -> u64 {
    let nanos = at.duration_since(Instant::ZERO).as_nanos() / TICK.as_nanos();
    u64::try_from(nanos).expect("a short run")
}

fn run(seed: u64, row: Row, raft: impl Into<Variants>) -> Ran {
    let raft = raft.into();
    let mut sim = Sim::new(SimConfig::new(seed));
    let id = sim.add_node();
    let env = sim.env(id);
    let config = RaftConfig {
        range: R1.get(),
        variants: raft,
        ..RaftConfig::default()
    };
    let voters = Configuration::of(&[ME, LEADER, ServerId(3)]);
    let core = |id: ServerId| Raft::new(id, voters.clone(), config.clone(), seed + id.0);
    let (inbox, local) = (Inbox::new(1 << 20), Queue::new());
    let began = Instant::ZERO + TICK * LED + Duration::from_millis(3);
    let host = Reader {
        env: env.clone(),
        did: Arc::default(),
        read: row.read,
        write: Duration::from_millis(15),
        row: began,
        deaf: row.deaf,
        peers: Mutex::new([LEADER, ServerId(3)].map(|peer| (peer, core(peer))).into()),
        inbox: inbox.clone(),
        local: local.clone(),
    };
    let did = host.did.clone();
    let mut cores = Cores::new(NodeVariants::correct());
    cores.insert(R1, core(ME));
    let node = NodeConfig {
        id: ME,
        tick: TICK,
        variants: NodeVariants::correct(),
        cores: raft,
        ranges: RangeVariants::correct(),
    };
    let mut node = Node::new(env.clone(), node, cores, Outbox::new(), host);
    env.clone().spawn("raft", {
        let (inbox, local) = (inbox.clone(), local.clone());
        async move {
            let _ = node.raft(&inbox, &local).await;
        }
    });
    sim.run_until(began);
    let before = did.lock().expect("the log").len();
    if row.at_once {
        local.push(Own::Write);
    }
    for id in 0..row.reads {
        local.push(Own::Read(id));
    }
    if row.removed {
        local.push(Own::Leaves);
    }
    sim.run_for(row.read * u32::try_from(row.reads).expect("a few reads") + TICK * 10);
    let did = did.lock().expect("the log").clone();
    let ticks = |of: &[(Did, Instant)]| of.iter().filter(|(did, _)| *did == Did::Tick).count();
    let deposed = sim.trace().iter().find_map(|record| match record.event {
        TraceEvent::RaftTerm {
            role: "follower", ..
        } if record.at >= began => Some(record.at),
        _ => None,
    });
    Ran {
        ticks_before: ticks(&did[..before]) as u64,
        did: did[before..].to_vec(),
        deposed,
    }
}

/// How many seeds a run has of each kind.
const SEEDS: u64 = 20;

/// A row that lasts longer than three ticks: twelve reads of 3 ms each.
fn over_three_ticks(at_once: bool) -> Row {
    Row {
        reads: 12,
        read: Duration::from_millis(3),
        at_once,
        deaf: false,
        removed: false,
    }
}

/// While a row of reads goes on every tick is stepped before the first read that begins after it
/// fell due, whether one event confirmed the reads or each came by itself. The reads keep their
/// order and each is served. The node as built steps no tick within a row that one event
/// confirmed, and lets the lot say where each read is an event of its own.
// D-279
#[test]
fn every_tick_that_is_due_is_stepped_before_the_next_read() {
    for at_once in [true, false] {
        let mut as_built = 0;
        for seed in 0..SEEDS {
            let ran = run(seed, over_three_ticks(at_once), Variant::Correct);
            let served = ran.served();
            let ids: Vec<u64> = served.iter().map(|&(id, ..)| id).collect();
            assert_eq!(ids, (0..12).collect::<Vec<_>>(), "seed {seed}: in order");
            assert_eq!(ran.before_a_due_tick(), 0, "seed {seed}: {served:?}");
            let (first, last) = (served[0], served[11]);
            let within = last.2 - first.2;
            assert!(within >= 3, "seed {seed}: {within} ticks within the row");
            let buggy = run(
                seed,
                over_three_ticks(at_once),
                Variant::ReadsBeforeADueTick,
            );
            assert_eq!(buggy.served().len(), 12, "seed {seed}: served as built");
            as_built += usize::from(buggy.before_a_due_tick() > 0);
        }
        let wanted = if at_once { SEEDS as usize } else { 1 };
        println!("at once {at_once}: a read went before a due tick as built on {as_built} seeds");
        assert!(
            as_built >= wanted,
            "as built on {as_built} of {SEEDS} seeds"
        );
    }
}

/// A tick between two reads that one event confirmed ends the office, since no peer answers any
/// more. The reads whose turn comes after it are given up, as those are that the core still
/// holds, and none of them is served.
// D-279
#[test]
fn a_read_whose_turn_comes_after_the_office_ended_is_given_up() {
    let row = Row {
        reads: 45,
        read: TICK,
        at_once: true,
        deaf: true,
        removed: false,
    };
    for seed in 0..SEEDS {
        let ran = run(seed, row, Variant::Correct);
        let deposed = ran.deposed.expect("check quorum ends the office");
        let (served, dropped) = (ran.served(), ran.dropped());
        assert_eq!(
            served.len() + dropped.len(),
            45,
            "seed {seed}: each is answered"
        );
        assert!(
            !served.is_empty() && !dropped.is_empty(),
            "seed {seed}: both"
        );
        assert!(
            served.iter().all(|&(_, at, _)| at < deposed),
            "seed {seed}: {served:?}"
        );
        assert!(
            dropped.iter().all(|&(_, at)| at >= deposed),
            "seed {seed}: {dropped:?}"
        );
        assert_eq!(ran.before_a_due_tick(), 0, "seed {seed}: {served:?}");
    }
}

/// Sixty reads of 4 ms last longer than two windows of check quorum. The answers of the peers wait
/// behind them, and one is taken from there before each tick that would end the office. So the node
/// leads on and serves them all. `WaitingAnswersDoNotCount` is the node that does not: its office
/// ends within the row that one event confirms, on every seed.
// D-279: the answers that wait count before an office ends.
#[test]
fn a_long_row_of_reads_does_not_end_the_office() {
    for at_once in [true, false] {
        let row = Row {
            reads: 60,
            read: Duration::from_millis(4),
            at_once,
            deaf: false,
            removed: false,
        };
        let mut as_built = 0;
        for seed in 0..SEEDS {
            let ran = run(seed, row, Variant::Correct);
            assert_eq!(
                ran.deposed, None,
                "seed {seed}, at once {at_once}: the office"
            );
            assert_eq!(ran.served().len(), 60, "seed {seed}, at once {at_once}");
            assert_eq!(ran.before_a_due_tick(), 0, "seed {seed}, at once {at_once}");
            let old = run(seed, row, Variant::WaitingAnswersDoNotCount);
            as_built += u64::from(old.deposed.is_some());
        }
        println!("at once {at_once}: the row ended the office as built on {as_built} seeds");
        if at_once {
            assert_eq!(as_built, SEEDS, "as built");
        }
    }
}

/// The range is held for its removal in the event that confirmed the reads, behind them. When
/// their turn comes another task may have taken its keys away, so none is served. The node as
/// built served them before it came to the hold.
// D-279
#[test]
fn a_read_whose_turn_comes_when_its_range_stands_still_is_given_up() {
    let row = Row {
        removed: true,
        ..over_three_ticks(true)
    };
    for seed in 0..SEEDS {
        let ran = run(seed, row, Variant::Correct);
        assert!(ran.served().is_empty(), "seed {seed}: {:?}", ran.served());
        let dropped: Vec<u64> = ran.dropped().into_iter().map(|(id, _)| id).collect();
        assert_eq!(dropped, (0..12).collect::<Vec<_>>(), "seed {seed}");
        let as_built = run(seed, row, Variant::ReadsBeforeADueTick);
        assert_eq!(as_built.served().len(), 12, "seed {seed}: before the hold");
    }
}
