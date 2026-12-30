//! A node that cannot go on stops: an error of its engine's flusher, of an install's switch, of an
//! apply or of its socket ends `run`, and other nodes lead what it led (D-294).

use ananke_env::NodeId;
use ananke_env::sim::{Refused, Sim, SimConfig};

use super::*;

const DIR: &str = "/n";
/// The range that the client writes to.
const WRITTEN: RangeId = RangeId(2);
/// How many tables at level 0 bring a compaction.
const LEVEL_0: usize = 4;

type Answers = Arc<Mutex<BTreeMap<u64, Outcome>>>;

/// What the disk of a node refuses, once.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Place {
    /// Nothing: the node loses power, and the others take as long as they take then.
    Crash,
    /// Nothing either: its socket ends.
    Socket,
    /// The write of a table in a flush.
    Flush,
    /// The write of a table in a compaction.
    Compaction,
    /// The creation of `CURRENT.tmp`, with which a flush switches to the manifest that it has
    /// written (#55).
    Switch,
    /// The write of an apply, into the log.
    ApplyWrites,
    /// The read of an apply, from a table: a compare-and-set looks at its key.
    ApplyReads,
    /// The same for an install that a follower makes.
    Install,
}

/// What came of three nodes of which one met `Place`.
struct Met {
    /// The errors with which `run` returned on that node, and how often it returned without one.
    errors: Vec<String>,
    unsaid: usize,
    /// How many of them came within two seconds, before any client asked again.
    early: usize,
    /// How many ranges it led, and how long after that each of them had another leader.
    led: usize,
    next: Option<Duration>,
    /// How many commands had no answer when the run ended, and how many were asked.
    left: usize,
    asked: usize,
    /// How far each node had applied the range that is written to, the one that met it first.
    applied: [Index; 3],
    /// How many tables that node put into its engine in the two seconds after that.
    tables: usize,
}

fn at(id: u64) -> SocketAddr {
    SocketAddr::from(([10, 0, 0, id as u8], 7000))
}

fn command(place: Place, n: u64) -> Command {
    let (key, value) = (Bytes::from(format!("k{n}")), Bytes::from(vec![7; 200]));
    match place {
        // Each looks at a key that the first writes have put, and that is in a table by now.
        Place::ApplyReads if n >= 60 => Command::Cas {
            key: Bytes::from(format!("k{}", n - 60)),
            expect: Some(value.clone()),
            value,
        },
        _ => Command::Put { key, value },
    }
}

/// Asks whoever leads the range for one command after the other. Where no answer comes for a while,
/// the next node is asked.
fn ask(
    sim: &Sim,
    node: NodeId,
    client: u64,
    commands: impl Iterator<Item = (u64, Command)> + Send + 'static,
    answers: Answers,
) {
    let env = sim.env(node);
    env.clone().spawn("client", async move {
        let sock = env.net().bind(at(client)).await.expect("bound");
        let mut target = 1;
        for (seq, command) in commands {
            let request = RangedRequest {
                range: WRITTEN,
                generation: FIRST_GENERATION,
                request: Request {
                    client,
                    seq,
                    command,
                },
            };
            loop {
                sock.send(at(target), request.encode()).await.expect("sent");
                let answer = pin!(async {
                    loop {
                        let (_, bytes) = sock.recv().await.expect("an answer");
                        let answer = RangedResponse::decode(bytes).expect("a response");
                        if answer.response.seq == seq {
                            break answer.response.reply;
                        }
                    }
                });
                let late = pin!(env.clock().sleep(Duration::from_millis(100)));
                match race(&env, answer, late).await {
                    Either::Left(Reply::Outcome(outcome)) => {
                        answers.lock().expect("the answers").insert(seq, outcome);
                        break;
                    }
                    Either::Left(Reply::NotLeader { leader: Some(id) }) => target = id.0,
                    _ => target = target % 3 + 1,
                }
                env.clock().sleep(Duration::from_millis(5)).await;
            }
        }
    });
}

/// Runs one step after the other until `node` has traced from `from` on what `seen` looks for.
fn until(sim: &mut Sim, node: NodeId, from: usize, mut seen: impl FnMut(&TraceEvent) -> bool) {
    let mut from = from;
    for _ in 0..20_000_000 {
        for record in sim.trace_from(from) {
            from += 1;
            if record.node == Some(node) && seen(&record.event) {
                return;
            }
        }
        sim.run_steps(1);
    }
    panic!("it was never traced");
}

/// Three nodes, one client, and a refusal at `place`: on the leader of the range, or on a follower
/// that makes an install. From the refusal on the client asks nothing more, so that nothing but the
/// refused operation can tell the node that it cannot go on. Two seconds later the node's process
/// ends, where `run` had returned, and starts again, and the commands that have no answer yet are
/// asked anew. `old` is the node before D-294.
fn met(seed: u64, place: Place, old: bool) -> Met {
    let mut sim = Sim::new(SimConfig::new(seed));
    let nodes = [1, 2, 3].map(|_| sim.add_node());
    let clients = sim.add_node();
    let errors: Arc<Mutex<Vec<(u64, String)>>> = Arc::default();
    let unsaid: Arc<Mutex<usize>> = Arc::default();
    let start = |sim: &mut Sim, id: u64| {
        let node = nodes[id as usize - 1];
        sim.set_disk_delay(node, Duration::from_millis(1), Duration::from_millis(3));
        let mut engine = EngineConfig::new(PathBuf::from(DIR));
        engine.memtable_bytes = 4096;
        engine.segment_bytes = 4096;
        engine.background_compaction = true;
        engine.l0_trigger = LEVEL_0;
        let mut variants = NodeVariants::correct();
        if old {
            engine.variant = ananke_storage::engine::Variant::FlusherEndsAlone;
            variants =
                NodeVariants::of(&[NodeVariant::ApplyFailsAlone, NodeVariant::SocketEndsUnsaid]);
        }
        let mut raft = RaftConfig::default();
        if place == Place::Install {
            raft.snapshot_threshold = 32;
        }
        let config = ServerConfig {
            id: ServerId(id),
            listen: at(id),
            servers: [1, 2, 3].map(|id| (ServerId(id), at(id))).to_vec(),
            ranges: vec![Range {
                id: WRITTEN,
                start: Bytes::from_static(b"a"),
                end: Bytes::from_static(b"z"),
            }],
            bootstrap: [1, 2, 3].map(ServerId).to_vec(),
            raft,
            lease_reads: true,
            engine,
            inbox_bytes: 1 << 20,
            snapshot_cap: 4,
            id_block: 8,
            refill_at: 2,
            merge_wait: None,
            merge_without: None,
            reads_outstanding: READS_OUTSTANDING,
            node: variants,
            range_variants: RangeVariants::correct(),
            rebalance: None,
            trace_rounds: false,
            identity: None,
        };
        let (env, errors, unsaid) = (sim.env(node), errors.clone(), unsaid.clone());
        env.clone().spawn("node", async move {
            match run(env, config).await {
                Err(error) => {
                    let of = (id, error.to_string());
                    errors.lock().expect("the errors").push(of);
                }
                Ok(()) => *unsaid.lock().expect("the count") += 1,
            }
        });
    };
    for id in 1..=3 {
        start(&mut sim, id);
    }
    let answers = Answers::default();
    let commands = (0..).map(move |n| (n, command(place, n)));
    ask(&sim, clients, 4, commands, answers.clone());
    let answered = |sim: &mut Sim, commands: usize| {
        while answers.lock().expect("the answers").len() < commands {
            sim.run_for(Duration::from_millis(10));
        }
    };
    answered(&mut sim, 70);
    // Who leads each range, from the trace.
    let leads = |sim: &Sim| -> BTreeMap<u64, u64> {
        let of = |event: &TraceEvent| match *event {
            TraceEvent::RaftLeader { server, range, .. } => Some((range, server)),
            _ => None,
        };
        let trace = sim.trace_from(0);
        trace
            .iter()
            .filter_map(|record| of(&record.event))
            .collect()
    };
    let leader = leads(&sim)[&WRITTEN.0];
    let it = if place == Place::Install {
        leader % 3 + 1
    } else {
        leader
    };
    let node = nodes[it as usize - 1];
    let disk = sim.env(node);
    let table = |path: &Path| {
        path.extension() == Some("sst".as_ref()) && path.parent() == Some(Path::new(DIR))
    };
    let refusal = match place {
        Place::Crash | Place::Socket => None,
        Place::Flush | Place::Compaction => {
            // A compaction comes right after the flush that makes the fourth table at level 0.
            let (mut tables, compacts) = (0, place == Place::Compaction);
            until(&mut sim, node, 0, |event| {
                match event {
                    TraceEvent::SstWritten { level: 0, .. } => tables += 1,
                    TraceEvent::CompactionWritten { level: 0, .. } => tables = 0,
                    _ => {}
                }
                matches!(event, TraceEvent::CurrentSwitched { .. })
                    && tables > 0
                    && compacts == (tables >= LEVEL_0)
            });
            Some((Refused::Write { kept: 0 }, table as fn(&Path) -> bool))
        }
        Place::Switch | Place::Install => {
            if place == Place::Install {
                sim.kill(node);
                let more = answers.lock().expect("the answers").len() + 150;
                answered(&mut sim, more);
                sim.restart(node);
                let from = sim.trace_len();
                start(&mut sim, it);
                // It is traced right before its manifest is written.
                until(&mut sim, node, from, |event| {
                    matches!(event, TraceEvent::SpanInstalled { .. })
                });
            }
            let switch: fn(&Path) -> bool = |path| path == Path::new("/n/CURRENT.tmp");
            Some((Refused::Create, switch))
        }
        Place::ApplyWrites | Place::ApplyReads => {
            // The client asks one command at a time, so nothing else is on its way between the
            // commit of an entry and its apply.
            let from = sim.trace_len();
            let commits = |event: &TraceEvent| match event {
                TraceEvent::RaftCommit { range, .. } => *range == WRITTEN.0,
                _ => false,
            };
            until(&mut sim, node, from, commits);
            if place == Place::ApplyReads {
                Some((Refused::Read, table as fn(&Path) -> bool))
            } else {
                let log: fn(&Path) -> bool = |path| path.extension() == Some("wal".as_ref());
                Some((Refused::Write { kept: 0 }, log))
            }
        }
    };
    if let Some((refused, means)) = refusal {
        disk.fs().refuse_next(refused, means);
        for _ in 0..50_000 {
            if !disk.fs().refusal_is_due() {
                break;
            }
            sim.run_for(Duration::from_micros(100));
        }
        assert!(
            !disk.fs().refusal_is_due(),
            "seed {seed}, {place:?}: it was not met"
        );
    }
    let led: Vec<u64> = leads(&sim)
        .into_iter()
        .filter_map(|(range, server)| (server == it).then_some(range))
        .collect();
    match place {
        Place::Crash => sim.crash(node),
        Place::Socket => sim.close_sockets(node),
        _ => {}
    }
    sim.crash(clients);
    sim.restart(clients);
    let (since, mut seen, mut tables) = (sim.now(), sim.trace_len(), 0);
    let (mut waits, mut next) = (led.clone(), None);
    while sim.now() < since + Duration::from_secs(2) {
        for record in sim.trace_from(seen) {
            seen += 1;
            match record.event {
                TraceEvent::RaftLeader { server, range, .. } if server != it => {
                    waits.retain(|waiting| *waiting != range);
                }
                TraceEvent::SstWritten { .. } if record.node == Some(node) => tables += 1,
                _ => {}
            }
        }
        if waits.is_empty() && next.is_none() {
            next = Some(sim.now() - since);
        }
        sim.run_for(Duration::from_millis(1));
    }
    let of_it = || -> Vec<String> {
        let errors = errors.lock().expect("the errors");
        let of = errors.iter().filter(|(id, _)| *id == it);
        of.map(|(_, error)| error.clone()).collect()
    };
    let early = of_it().len();
    if place == Place::Crash || early > 0 {
        if place != Place::Crash {
            sim.kill(node);
        }
        sim.restart(node);
        start(&mut sim, it);
        sim.run_for(Duration::from_secs(1));
    }
    let asked = answers.lock().expect("the answers").len() as u64 + 1;
    for client in 5..8 {
        let answered = answers.lock().expect("the answers").clone();
        let left = (0..asked).filter(move |n| !answered.contains_key(n));
        let again = left.map(move |n| (n, command(place, n)));
        ask(&sim, clients, client, again, answers.clone());
        sim.run_for(Duration::from_secs(1));
    }
    let applied_by = |id: u64| {
        let of = |event: &TraceEvent| match *event {
            TraceEvent::RaftApply {
                server,
                range,
                index,
                ..
            } if (server, range) == (id, WRITTEN.0) => Some(index),
            _ => None,
        };
        let trace = sim.trace_from(0);
        let applied = trace.iter().filter_map(|record| of(&record.event));
        applied.max().unwrap_or(0)
    };
    let unsaid = *unsaid.lock().expect("the count");
    Met {
        errors: of_it(),
        unsaid,
        early,
        led: led.len(),
        next,
        left: asked as usize - answers.lock().expect("the answers").len(),
        asked: asked as usize,
        applied: [it, it % 3 + 1, (it + 1) % 3 + 1].map(applied_by),
        tables,
    }
}

/// A node whose disk refuses an operation that its flusher, an install's switch or an apply needs
/// stops with that error, though no client asks it for anything more. Each range that it led has
/// another leader within the second that a loss of power is given too, and each command gets its
/// answer. After its next start the node has applied all that the others have (#432, #455, #55).
///
/// The pair is the node as it was, `ApplyFailsAlone` with an engine under `FlusherEndsAlone`. On
/// the same seeds it goes on. After an apply that failed the range answers nobody, for as long as
/// nobody writes more: a refused write has ended the log, so the next one of any range stops the
/// node, and after a refused read not even that does. After an error of the flusher or of an
/// install's switch the node makes no table any more, and a follower whose install failed so is
/// never brought up to the others. After an error of its socket it stops too, and `run` returns no
/// error, as though somebody had asked it to end.
// D-294: an error of the flusher or of an apply ends the server.
#[test]
fn a_node_whose_apply_flusher_or_install_fails_stops_and_others_lead() {
    for (place, says) in [
        (Place::Crash, None),
        (Place::Socket, Some("socket closed")),
        (Place::Flush, Some("the disk refused the write")),
        (Place::Compaction, Some("the disk refused the write")),
        (Place::Switch, Some("the disk refused the creation")),
        (Place::ApplyWrites, Some("the disk refused the write")),
        (Place::ApplyReads, Some("the disk refused the read")),
        (Place::Install, Some("the disk refused the creation")),
    ] {
        let (mut longest, mut ranges, mut asked) = (Duration::ZERO, 0, 0);
        let (mut unanswered, mut behind) = (0, 0);
        for seed in 0..8 {
            let of = format!("seed {seed}, {place:?}");
            let right = met(seed, place, false);
            assert_eq!(right.errors, Vec::from_iter(says), "{of}");
            let next = right.next.expect("others lead what it led");
            assert!(next < Duration::from_secs(1), "{of}: after {next:?}");
            assert!(right.led > 0 || place == Place::Install, "{of}");
            assert_eq!(right.left, 0, "{of}: of {} commands", right.asked);
            let [first, second, third] = right.applied;
            assert!(
                first == second && second == third,
                "{of}: {:?}",
                right.applied
            );
            longest = longest.max(next);
            (ranges, asked) = (ranges + right.led, asked + right.asked);
            if place == Place::Crash {
                continue;
            }
            let old = met(seed, place, true);
            assert_eq!(right.unsaid, 0, "{of}");
            if place == Place::Socket {
                assert_eq!((old.errors.len(), old.unsaid), (0, 1), "{of}");
                assert!(old.next.is_some(), "{of}: it has stopped too");
                continue;
            }
            // A refused write of an apply has ended the log too (D-275), so the next write of any
            // range ends the node: a client's command, two seconds later.
            let writes = place == Place::ApplyWrites;
            assert_eq!(old.early, 0, "{of}: {:?}", old.errors);
            let ends = usize::from(writes);
            assert_eq!(old.errors.len(), ends, "{of}: {:?}", old.errors);
            assert!(old.next.is_none() || old.led == 0, "{of}: {:?}", old.next);
            // An apply that fails leaves the flusher at work, and each of the other refusals ends
            // it.
            let reads = place == Place::ApplyReads;
            assert!(old.tables == 0 || reads || writes, "{of}: {}", old.tables);
            // Nobody answers for the range while its leader goes on. Where a command has ended that
            // node, the others do, and how many answers come before the run ends is the seed's.
            assert!(writes || (old.left > 0) == reads, "{of}: {}", old.left);
            unanswered += usize::from(old.left > 0);
            behind += usize::from(old.applied[0] < old.applied[1]);
        }
        println!(
            "{place:?}: others led {ranges} ranges after {longest:?} at the latest, {asked} \
             commands; the node as it was went on, left commands without an answer on \
             {unanswered} of 8 seeds, and stayed behind on {behind}"
        );
        // Nobody starts that node again, and one whose flusher has ended still applies.
        let stays = matches!(
            place,
            Place::ApplyWrites | Place::ApplyReads | Place::Install
        );
        assert_eq!(behind, if stays { 8 } else { 0 }, "{place:?}");
    }
}
