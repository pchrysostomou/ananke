//! Trial only: `Engine::scan_numbered` against a model that keeps every write by its number.
use std::collections::BTreeMap;
use std::future::Future;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::Environment;
use ananke_env::sim::{Sim, SimConfig, SimEnv};
use ananke_storage::engine::Variant;
use ananke_storage::{Engine, EngineConfig, Seq, WriteBatch, wal};
use bytes::Bytes;

const KEYS: u64 = 24;
type Model = BTreeMap<Bytes, BTreeMap<Seq, Option<Bytes>>>;

struct Draw(u64);
impl Draw {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) % n
    }
}

fn key(n: u64) -> Bytes {
    Bytes::from(format!("k{n:02}"))
}

fn at(model: &Model, version: Seq, from: &Bytes, to: &Bytes) -> Vec<(Bytes, Seq, Bytes)> {
    let mut out = Vec::new();
    for (key, writes) in model.range(from.clone()..to.clone()) {
        if let Some((number, Some(value))) = writes.range(..=version).next_back() {
            out.push((key.clone(), *number, value.clone()));
        }
    }
    out
}

#[derive(Clone, Copy, Debug, Default)]
struct Seen {
    scans: u64,
    installs: u64,
    deletes: u64,
    beside: u64,
    old_snapshots: u64,
    installed_keys: u64,
    later_keys: u64,
}

async fn phase(env: SimEnv, seed: u64, part: u64, mut model: Model) -> (Model, Seen) {
    let mut draw = Draw((seed * 3 + part + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    let config = EngineConfig {
        dir: "/db".into(),
        memtable_bytes: [200, 600, 4000][(seed % 3) as usize],
        segment_bytes: 4096,
        variant: Variant::Correct,
        wal_variant: wal::Variant::Correct,
        refuse_log_damage: false,
        allow_head_gap: false,
        allow_manifest_fallback: false,
        l0_trigger: 2 + (seed % 3) as usize,
        level_base_bytes: 1024,
        sst_bytes: 300,
        background_compaction: seed % 4 != 0,
        quiesce_on_loss: false,
    };
    let (db, _) = Engine::open(env.clone(), config).await.expect("opens");
    let mut seen = Seen::default();
    let mut held = Vec::new();
    let mut value = 0u64;
    let mut write = |draw: &mut Draw, from: u64, to: u64| {
        value += 1;
        let key = key(from + draw.below(to - from));
        let put = (draw.below(3) != 0).then(|| Bytes::from(format!("p{part}v{value:05}")));
        (key, put)
    };
    for step in 0..90u64 {
        match draw.below(12) {
            0..=6 => {
                let mut batch = WriteBatch::new();
                let mut last = BTreeMap::new();
                for _ in 0..=draw.below(3) {
                    let (key, put) = write(&mut draw, 0, KEYS);
                    match &put {
                        Some(value) => batch.put(key.clone(), value.clone()),
                        None => batch.delete(key.clone()),
                    };
                    last.insert(key, put);
                }
                let number = db.write(batch, true).await.expect("a write");
                for (key, put) in last {
                    model.entry(key).or_default().insert(number, put);
                }
            }
            7 | 8 => {
                // An install over a wider span than its source, with writes beside it.
                let from = draw.below(KEYS - 4);
                let to = from + 3 + draw.below(KEYS - from - 3);
                let mid = from + 1 + draw.below(to - from - 1);
                let dir = PathBuf::from(format!("/ckpt-{part}-{step}"));
                let (low, middle, high) = (key(from), key(mid), key(to));
                let now = db.snapshot().version();
                let took = at(&model, now, &low, &middle);
                db.checkpoint_spans(&[&low[..]..&middle[..]], &dir).await.expect("a checkpoint");
                for _ in 0..draw.below(4) {
                    let (key, put) = write(&mut draw, from, to);
                    let number = match put.clone() {
                        Some(value) => db.put(key.clone(), value).await,
                        None => db.delete(key.clone()).await,
                    };
                    model.entry(key).or_default().insert(number.expect("a write"), put);
                }
                let source = db.open_span_source(&dir).await.expect("a source");
                let mut repair = WriteBatch::new();
                let repairs = draw.below(2) == 0;
                if repairs {
                    repair.put(low.clone(), Bytes::from_static(b"repaired"));
                }
                let install = db.install_spans(vec![low.clone()..high.clone()], source, repair);
                let number = install.seq().expect("numbered");
                assert_eq!(install.repair_seq(), repairs.then_some(number + 1));
                let top = install.repair_seq().unwrap_or(number);
                let mut late = Vec::new();
                for _ in 0..draw.below(4) {
                    let (key, put) = write(&mut draw, 0, KEYS);
                    let write = match put.clone() {
                        Some(value) => db.put(key.clone(), value),
                        None => db.delete(key.clone()),
                    };
                    late.push((key, put, write.await.expect("a write")));
                    seen.beside += 1;
                }
                install.await.expect("an install");
                seen.installs += 1;
                for (_, writes) in model.range_mut(low.clone()..high.clone()) {
                    writes.retain(|of, _| *of > top);
                }
                for (key, _, value) in took {
                    model.entry(key).or_default().insert(number, Some(value));
                }
                if repairs {
                    model.entry(low.clone()).or_default()
                        .insert(top, Some(Bytes::from_static(b"repaired")));
                }
                for (key, put, of) in late {
                    assert!(of > top, "{of} after {top}");
                    model.entry(key).or_default().insert(of, put);
                }
                // The rule of check 24, asked of the part past the source.
                let read = db.snapshot();
                let rest = db.scan_numbered(&middle[..]..&high[..], &read).await.expect("a scan");
                assert!(rest.iter().all(|(_, of, _)| *of > top), "seed {seed}: {rest:?} past {top}");
                seen.later_keys += rest.len() as u64;
                let put_in = db.scan_numbered(&low[..]..&middle[..], &read).await.expect("a scan");
                seen.installed_keys += put_in.iter().filter(|(_, of, _)| *of <= top).count() as u64;
            }
            9 => {
                let from = draw.below(KEYS - 1);
                let to = from + 1 + draw.below(KEYS - from);
                let gone = db.delete_range(key(from)..key(to));
                let number = gone.seq().expect("numbered");
                gone.await.expect("a range delete");
                for (_, writes) in model.range_mut(key(from)..key(to)) {
                    writes.retain(|of, _| *of > number);
                }
                seen.deletes += 1;
            }
            10 => {
                if held.len() == 3 {
                    held.remove(draw.below(3) as usize);
                }
                held.push(db.snapshot());
            }
            _ => {
                env.clock_sleep(Duration::from_millis(1 + draw.below(20))).await;
            }
        }
        let from = draw.below(KEYS);
        let to = from + 1 + draw.below(KEYS - from);
        let (from, to) = (key(from), key(to));
        let now = db.snapshot();
        for (old, snapshot) in held.iter().map(|s| (true, s)).chain([(false, &now)]) {
            let found = db.scan_numbered(&from[..]..&to[..], snapshot).await.expect("a scan");
            let asks = at(&model, snapshot.version(), &from, &to);
            assert_eq!(found, asks, "seed {seed}, part {part}, step {step}, at {}", snapshot.version());
            let plain = db.scan(&from[..]..&to[..], snapshot).await.expect("a scan");
            let asks: Vec<_> = asks.into_iter().map(|(key, _, value)| (key, value)).collect();
            assert_eq!(plain, asks, "seed {seed}, part {part}, step {step}");
            seen.scans += 1;
            seen.old_snapshots += u64::from(old);
        }
    }
    (model, seen)
}

trait Sleeps {
    fn clock_sleep(&self, time: Duration) -> impl Future<Output = ()> + Send;
}
impl Sleeps for SimEnv {
    fn clock_sleep(&self, time: Duration) -> impl Future<Output = ()> + Send {
        use ananke_env::Clock;
        let env = self.clone();
        async move { env.clock().sleep(time).await }
    }
}

#[test]
fn a_numbered_scan_says_the_number_of_the_write_that_the_read_sees() {
    let mut all = Seen::default();
    for seed in 0..1500u64 {
        let mut config = SimConfig::new(seed);
        config.fs.latency_max = Duration::from_micros(200);
        let mut sim = Sim::new(config);
        let node = sim.add_node();
        let mut model = Model::new();
        for part in 0..3 {
            let out: Arc<Mutex<Option<(Model, Seen)>>> = Arc::default();
            let (env, o, before) = (sim.env(node), out.clone(), std::mem::take(&mut model));
            env.clone().spawn("phase", async move {
                let done = phase(env, seed, part, before).await;
                *o.lock().unwrap() = Some(done);
            });
            for _ in 0..600 {
                if out.lock().unwrap().is_some() {
                    break;
                }
                sim.run_for(Duration::from_millis(100));
            }
            let (after, seen) = out.lock().unwrap().take().expect("the phase ends");
            model = after;
            all.scans += seen.scans;
            all.installs += seen.installs;
            all.deletes += seen.deletes;
            all.beside += seen.beside;
            all.old_snapshots += seen.old_snapshots;
            all.installed_keys += seen.installed_keys;
            all.later_keys += seen.later_keys;
            sim.crash(node);
            sim.restart(node);
        }
    }
    println!("DELTA-C-MODEL {all:?}");
}
