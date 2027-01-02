//! A disk that is slower than the writers: they wait for room, and the full memtables that wait for
//! the flusher stay within their bound (D-331, ananke#456).
//!
//! Each write of a table takes two milliseconds here, and eight writers never pause. The known-broken
//! pair is [`Variant::QueueHasNoBound`], the engine as it was, on the same seeds.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::sim::{Refused, Sim, SimConfig, SimEnv};
use ananke_env::{Environment, NodeId, TraceEvent};
use ananke_storage::engine::Variant;
use ananke_storage::{Engine, EngineConfig, Memtable, Value, WriteBatch};
use bytes::Bytes;

/// How many full memtables may wait.
const BOUND: usize = 3;
const WRITERS: u64 = 8;
const WRITES: u64 = 40;
const SEEDS: u64 = 20;
/// More than any run here needs.
const LONG: Duration = Duration::from_secs(20);

fn is_a_table(path: &Path) -> bool {
    path.extension().is_some_and(|extension| extension == "sst")
}

fn config(variant: Variant) -> EngineConfig {
    let mut config = EngineConfig::new("/db".into());
    config.memtable_bytes = 2000;
    config.full_memtables = BOUND;
    config.segment_bytes = 4096;
    config.level_base_bytes = 64 << 10;
    config.sst_bytes = 16 << 10;
    config.refuse_log_damage = true;
    config.variant = variant;
    config
}

fn key(writer: u64, write: u64) -> Bytes {
    Bytes::from(format!("w{writer}-{write:03}"))
}

fn value(writer: u64, write: u64) -> Bytes {
    Bytes::from(format!("{writer}-{write:03}-{}", "x".repeat(200)))
}

/// What the writers did and were told.
#[derive(Default)]
struct Seen {
    /// Each record that has a number: whose it is and which of his.
    numbered: BTreeMap<u64, (u64, u64)>,
    /// The numbers of those whose writer was told that they are done.
    done: BTreeSet<u64>,
    /// Who waits for room, and with which of his writes.
    waits: BTreeMap<u64, u64>,
    /// How many writes found no room when they asked.
    waited: usize,
    /// The writers that are through, and those that got an error.
    through: usize,
    errors: Vec<String>,
}

/// Writes one key of its own after the other, and with each of them the one key that all writers have.
async fn write_on(db: Arc<Engine<SimEnv>>, writer: u64, seen: Arc<Mutex<Seen>>) {
    for write in 0..WRITES {
        {
            let mut seen = seen.lock().unwrap();
            seen.waits.insert(writer, write);
            seen.waited += usize::from(!db.has_room());
        }
        db.room().await;
        let mut batch = WriteBatch::new();
        batch.put(key(writer, write), value(writer, write));
        batch.put(Bytes::from_static(b"last"), value(writer, write));
        let asked = db.write(batch, true);
        {
            let mut seen = seen.lock().unwrap();
            seen.waits.remove(&writer);
            let before = seen.numbered.insert(asked.seq(), (writer, write));
            assert_eq!(before, None, "a number was given twice");
        }
        match asked.await {
            Ok(seq) => assert!(seen.lock().unwrap().done.insert(seq)),
            Err(error) => {
                seen.lock().unwrap().errors.push(error.to_string());
                return;
            }
        }
    }
    seen.lock().unwrap().through += 1;
}

struct Writing {
    sim: Sim,
    node: NodeId,
    db: Arc<Engine<SimEnv>>,
    seen: Arc<Mutex<Seen>>,
    writers: u64,
}

type Out<T> = Arc<Mutex<Option<T>>>;

/// Runs `work` on `node` until it is done.
fn until_done<T: Send + 'static>(
    sim: &mut Sim,
    node: NodeId,
    what: &str,
    work: impl Future<Output = T> + Send + 'static,
) -> T {
    let out: Out<T> = Arc::default();
    let to = out.clone();
    sim.env(node).spawn("test", async move {
        let done = work.await;
        *to.lock().unwrap() = Some(done);
    });
    let end = sim.now() + LONG;
    while out.lock().unwrap().is_none() {
        assert!(sim.now() < end, "{what} does not come to its end");
        sim.run_for(Duration::from_millis(1));
    }
    out.lock().unwrap().take().unwrap()
}

/// The keys that no writer writes: what the node itself has to do with.
const OTHERS: std::ops::Range<&[u8]> = b"a"..b"b";

/// Eight writers at work on a store whose tables are slow to write.
fn writing(variant: Variant, seed: u64) -> Writing {
    at_work(config(variant), seed, WRITERS)
}

fn at_work(config: EngineConfig, seed: u64, writers: u64) -> Writing {
    let mut of_run = SimConfig::new(seed);
    of_run.fs.latency_min = Duration::from_micros(10);
    of_run.fs.latency_max = Duration::from_micros(100);
    let mut sim = Sim::new(of_run);
    let node = sim.add_node();
    sim.slow_writes(node, is_a_table, Duration::from_millis(2));
    let env = sim.env(node);
    let opened = until_done(&mut sim, node, "the open", async move {
        let db = Engine::open(env, config).await.unwrap().0;
        for other in 0..10 {
            let other = Bytes::from(format!("a{other}"));
            db.put(other.clone(), other).await.unwrap();
        }
        db
    });
    let (db, seen) = (Arc::new(opened), Arc::new(Mutex::new(Seen::default())));
    for writer in 0..writers {
        let work = write_on(db.clone(), writer, seen.clone());
        sim.env(node).spawn("writer", work);
    }
    Writing {
        sim,
        node,
        db,
        seen,
        writers,
    }
}

impl Writing {
    /// Goes on until no writer is at work any more.
    fn run_to_the_end(&mut self) {
        let end = self.sim.now() + LONG;
        let writers = self.writers as usize;
        let at_work = |seen: &Seen| writers - seen.through - seen.errors.len();
        while at_work(&self.seen.lock().unwrap()) > 0 && self.sim.now() < end {
            self.sim.run_for(Duration::from_millis(1));
        }
        let seen = self.seen.lock().unwrap();
        assert_eq!(
            at_work(&seen),
            0,
            "writers have no answer: {:?}",
            seen.waits
        );
    }

    /// Goes on for `time` and then to the next moment at which a writer waits for room.
    fn run_to_a_wait(&mut self, time: Duration) {
        self.sim.run_for(time);
        while self.seen.lock().unwrap().waits.is_empty() {
            assert_eq!(self.sim.run_steps(1), 1, "no writer ever waited");
        }
    }

    /// The most full memtables that waited for the flusher at one time.
    fn most(&self) -> usize {
        let (mut now, mut most) = (0_usize, 0);
        for record in self.sim.trace() {
            match record.event {
                TraceEvent::MemtableRotated { .. } => now += 1,
                TraceEvent::MemtableFlushed { .. } => now -= 1,
                _ => {}
            }
            most = most.max(now);
        }
        most
    }

    /// How often the writers began to wait, and how often that had an end.
    fn waits(&self) -> (usize, usize) {
        let trace = self.sim.trace();
        let count = |what: fn(&TraceEvent) -> bool| trace.iter().filter(|r| what(&r.event)).count();
        (
            count(|event| matches!(event, TraceEvent::EngineFull { .. })),
            count(|event| matches!(event, TraceEvent::EngineHasRoom { .. })),
        )
    }

    /// The store after a loss of power: every record that a writer was told of is there, and they are
    /// whole up to the last one there, in the order of their numbers. Returns how many there are.
    fn after_a_loss_of_power(mut self) -> usize {
        self.sim.crash(self.node);
        drop(self.db);
        self.sim.restart(self.node);
        self.sim.slow_writes(self.node, is_a_table, Duration::ZERO);
        let env = self.sim.env(self.node);
        let found = until_done(&mut self.sim, self.node, "the next open", async move {
            let (db, _) = Engine::open(env, config(Variant::Correct)).await.unwrap();
            let all = db.scan(OTHERS.end..b"z", &db.snapshot()).await.unwrap();
            all.into_iter().collect::<BTreeMap<Bytes, Bytes>>()
        });
        let seen = self.seen.lock().unwrap();
        let there = |of: &(u64, u64)| match found.get(&key(of.0, of.1)) {
            Some(read) => {
                assert_eq!(*read, value(of.0, of.1));
                true
            }
            None => false,
        };
        let whole = seen.numbered.values().take_while(|of| there(of)).count();
        let kept = seen.numbered.values().filter(|of| there(of)).count();
        assert_eq!(kept, whole, "a record is there, and one before it is not");
        for seq in &seen.done {
            assert!(
                there(&seen.numbered[seq]),
                "record {seq} was done and is gone"
            );
        }
        let more = found.len() - usize::from(whole > 0) - whole;
        assert_eq!(more, 0, "keys are there that never got a number");
        let last = seen.numbered.values().take(whole).next_back();
        let last = last.map(|&(writer, write)| value(writer, write));
        assert_eq!(
            found.get(&b"last"[..]),
            last.as_ref(),
            "the last one counts"
        );
        whole
    }
}

/// The bound holds, and it is reached. Every write has its answer, and after a loss of power every
/// one of them is there, in the order of their numbers. On the same seeds the engine as it was takes
/// whatever comes, and the full memtables pile up.
// D-331: the full memtables have a bound.
#[test]
fn a_disk_that_is_slower_than_the_writers_makes_them_wait() {
    for seed in 0..SEEDS {
        let mut run = writing(Variant::Correct, seed);
        run.run_to_the_end();
        let most = run.most();
        assert!(
            most <= BOUND,
            "seed {seed}: {most} full memtables waited for the flusher, where {BOUND} may"
        );
        assert_eq!(most, BOUND, "seed {seed}: the queue was never full");
        let waited = {
            let seen = run.seen.lock().unwrap();
            assert_eq!(seen.errors, Vec::<String>::new());
            seen.waited
        };
        let (began, ended) = run.waits();
        assert!(began > 0, "seed {seed}: nobody waited");
        assert!(
            4 * began <= waited,
            "seed {seed}: {began} times in the trace for {waited} writes that waited"
        );
        assert_eq!(
            began, ended,
            "seed {seed}: each wait has an end in the trace"
        );
        let all = run.after_a_loss_of_power();
        assert_eq!(all as u64, WRITERS * WRITES, "seed {seed}");

        let mut old = writing(Variant::QueueHasNoBound, seed);
        old.run_to_the_end();
        let most_then = old.most();
        println!(
            "seed {seed}: {most} full memtables at most, {waited} writes waited in {began} times, \
             and {most_then} memtables without a bound"
        );
        assert!(
            most_then > 2 * BOUND,
            "seed {seed}: {most_then} without a bound"
        );
        assert_eq!(old.waits(), (0, 0));
    }
}

/// The power goes while writers wait for room. Nobody was told that a write is done which still
/// waited, and nothing of such a write is there.
// D-331: the full memtables have a bound.
#[test]
fn a_write_that_waits_for_room_leaves_nothing_behind_a_loss_of_power() {
    for seed in 0..SEEDS {
        let mut run = writing(Variant::Correct, seed);
        run.run_to_a_wait(Duration::from_millis(5 + 3 * seed));
        {
            let seen = run.seen.lock().unwrap();
            let waited = seen.waits.values().next().is_some();
            assert!(waited, "seed {seed}: nobody waits as the power goes");
            let numbered: BTreeSet<_> = seen.numbered.values().copied().collect();
            for (&writer, &write) in &seen.waits {
                assert!(!numbered.contains(&(writer, write)), "seed {seed}");
            }
        }
        let there = run.after_a_loss_of_power();
        assert!(there > 0, "seed {seed}: nothing was written before that");
    }
}

/// An engine that ends lets go of those who wait, and each gets the error that it ended with: one of
/// the disk, or the word that another store takes its place.
// D-331: the full memtables have a bound.
#[test]
fn nobody_waits_for_an_engine_that_has_ended() {
    for (fails, says) in [(true, "the disk refused"), (false, "another store takes")] {
        for seed in 0..SEEDS {
            let mut run = writing(Variant::Correct, seed);
            run.run_to_a_wait(Duration::from_millis(5 + 3 * seed));
            if fails {
                let disk = run.sim.env(run.node);
                disk.fs()
                    .refuse_next(Refused::Write { kept: 0 }, is_a_table);
            } else {
                let db = run.db.clone();
                let retired = async move { db.retire().await };
                until_done(&mut run.sim, run.node, "the retirement", retired);
            }
            run.run_to_the_end();
            let seen = run.seen.lock().unwrap();
            assert_eq!(seen.errors.len() as u64, WRITERS, "seed {seed}");
            let same = seen.errors.iter().all(|error| error.starts_with(says));
            assert!(same, "seed {seed}: {:?}", seen.errors);
        }
    }
}

/// A write that nobody awaits is in the log and in no memtable until a later one has its answer. It
/// does not count, or a room that such writes fill would never come.
// D-331: the full memtables have a bound.
#[test]
fn a_write_that_nobody_awaits_holds_nobody_back() {
    let mut sim = Sim::new(SimConfig::new(1));
    let node = sim.add_node();
    let env = sim.env(node);
    let read = until_done(&mut sim, node, "a write behind them", async move {
        let (db, _) = Engine::open(env, config(Variant::Correct)).await.unwrap();
        for write in 0..WRITES {
            drop(db.put(key(0, write), value(0, write)));
        }
        db.room().await;
        db.put(key(1, 0), value(1, 0)).await.unwrap();
        db.get(&key(0, WRITES - 1)).await.unwrap()
    });
    assert_eq!(read, Some(value(0, WRITES - 1)));
}

/// Where one full memtable may wait, every call to those who wait counts. Three writers fill no
/// memtable at one time, so none is flushed that would call them. The first one whose write is done
/// has often brought those of the others to the memtable with his own: they count twice then, until
/// their writers hear of them.
// D-331: the full memtables have a bound.
#[test]
fn a_bound_of_one_holds_nobody_back_for_good() {
    for seed in 0..SEEDS {
        let mut store = config(Variant::Correct);
        store.full_memtables = 1;
        let mut run = at_work(store, seed, 3);
        run.run_to_the_end();
        let most = run.most();
        assert_eq!(most, 1, "seed {seed}: as many full memtables waited");
        assert_eq!(
            run.after_a_loss_of_power() as u64,
            3 * WRITES,
            "seed {seed}"
        );
    }
}

/// A memtable that is full to the byte is not rotated before the next write, which has to come for
/// that.
// D-331: the full memtables have a bound.
#[test]
fn a_memtable_that_is_full_to_the_byte_holds_nobody_back() {
    let mut sim = Sim::new(SimConfig::new(1));
    let node = sim.add_node();
    let one = Memtable::new(1);
    one.apply(1, key(0, 0), Value::Live(value(0, 0)));
    let mut store = config(Variant::Correct);
    (store.full_memtables, store.memtable_bytes) = (1, 4 * one.bytes());
    let env = sim.env(node);
    let writes = async move {
        let (db, _) = Engine::open(env, store).await.unwrap();
        for write in 0..WRITES {
            db.room().await;
            db.put(key(0, write), value(0, write)).await.unwrap();
        }
    };
    until_done(
        &mut sim,
        node,
        "the filling of memtables to the byte",
        writes,
    );
    // Each is rotated by the write behind the one that filled it.
    let rotated = |record: &ananke_env::sim::TraceRecord| match record.event {
        TraceEvent::MemtableRotated { entries, .. } => Some(entries),
        _ => None,
    };
    let rotated: Vec<u64> = sim.trace().iter().filter_map(rotated).collect();
    assert_eq!(rotated, vec![5; WRITES as usize / 5]);
}

/// What the engine does for itself and for a node gets through while writers wait: a copy of a span, an
/// install of it over another span, and the removal of that one. An install ends the memtable that is
/// being filled, which so adds one to the queue that is not full.
// D-331: the full memtables have a bound.
#[test]
fn a_copy_an_install_and_a_removal_get_through_while_writers_wait() {
    for seed in 0..SEEDS {
        let mut run = writing(Variant::Correct, seed);
        run.run_to_a_wait(Duration::from_millis(5 + 3 * seed));
        let db = run.db.clone();
        let (copied, left) =
            until_done(&mut run.sim, run.node, "the work of the node", async move {
                let copy = Path::new("/copy");
                db.checkpoint_span(OTHERS, copy).await.expect("a copy");
                let source = db.open_span_source(copy).await.expect("its source");
                let others = Bytes::from_static(OTHERS.start)..Bytes::from_static(OTHERS.end);
                let installed = db.install_span(others.clone(), source).await;
                db.delete_range(others).await.expect("a removal");
                let left = db.scan(OTHERS, &db.snapshot()).await.unwrap();
                (installed.expect("an install").keys, left.len())
            });
        assert_eq!((copied, left), (10, 0), "seed {seed}");
        run.run_to_the_end();
        let most = run.most();
        assert!(
            most <= BOUND + 1,
            "seed {seed}: {most} memtables waited for the flusher, where {BOUND} and one may"
        );
        let all = run.after_a_loss_of_power();
        assert_eq!(all as u64, WRITERS * WRITES, "seed {seed}");
    }
}
