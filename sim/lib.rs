//! Simulation scenarios for ananke.
//!
//! Each scenario is a module in this directory that builds a small cluster under
//! [`ananke_env::sim::Sim`], injects faults, and returns a report with the trace it
//! produced. Integration tests under `tests/` drive the scenarios and check
//! properties such as byte-identical traces for equal seeds (SPEC.md §1.6).
//!
//! Every sweep runs [`seeds`] consecutive seeds, in parallel through [`sweep`]
//! (D-040), in four tiers: 20 by default and under `scripts/gate.sh`, 100 in CI,
//! 1000 at the premerge, which runs on GitHub in the nightly workflow's own jobs
//! (`tier=premerge`, or `tier=both` on a pull request's head before its merge, D-154)
//! and on the machine in front of you as `scripts/premerge.sh`, and 10 000 in the
//! nightly workflow on GitHub, the only place ten thousand run. Every tier builds in
//! the `sweep` profile, release with its checks on (D-197, D-205). A sweep
//! of a released phase's system runs [`released_seeds`] instead, which the premerge
//! alone lowers, to CI's hundred (D-094). A seed that fails a sweep has its
//! trace written through [`write_trace`] so the nightly can upload it and the studio
//! can open it. A seed that panics never gets that far, so [`sweep`] names it and
//! writes its trace beside the others (D-198).

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Mutex;

use ananke_env::sim::TraceRecord;
use ananke_env::{Environment, File, FileSystem, OpenOptions, RealEnv};
use ananke_raft::invariants::Traced;
use bytes::Bytes;

pub mod echo;
pub mod engine;
pub mod folds;
pub mod install;
pub mod lin;
pub mod membership;
pub mod r#move;
pub mod parallel;
#[cfg(test)]
mod profile;
pub mod quorum;
pub mod raft;
pub mod ranges;
pub mod reseed;
pub mod shard;
pub mod split;
pub mod wal;

pub use parallel::{
    VariantOutcome, assert_decided, say, sweep, tally, variant_violation, verdict, violations,
};

/// The records as the log invariants read them: each event with the node that
/// traced it ([`Traced`]). Every `Raft*` event about a replica names its server,
/// and the two range events the checks fold — `RangeCreated`, which sets a
/// replica's floor, and `RangeRemoved`, which ends a replica's memory — name their
/// range and are recorded with their node alone (SHARD.md §8). A scenario's node
/// ids are its server ids.
// PROPOSED(D-071): checks 1 to 4 keyed by group.
pub fn traced(records: &[TraceRecord]) -> impl Iterator<Item = Traced<'_>> {
    records
        .iter()
        .map(|record| Traced::new(record.node.map(|node| u64::from(node.get())), &record.event))
}

/// The default number of seeds a sweep runs.
pub const DEFAULT_SEEDS: u64 = 20;

/// The configured `ANANKE_SEEDS` count, or [`DEFAULT_SEEDS`] when unset.
///
/// # Panics
///
/// Panics if the configured count is not an unsigned 64-bit integer.
#[must_use]
pub fn seeds() -> u64 {
    configured_seeds("ANANKE_SEEDS").unwrap_or(DEFAULT_SEEDS)
}

/// How many seeds a sweep of a *released* phase's system runs: `ANANKE_RELEASED_SEEDS`
/// when set, otherwise [`seeds`]. Phase 1's storage sweeps (`echo`, `wal`, the
/// engine sweep and its Phase 1 variants) and Phase 2's one-group Raft sweeps (every
/// sweep of `sim/tests/raft.rs`) call this instead of [`seeds`]. `scripts/premerge.sh`
/// and the premerge tier of `nightly.yml` (D-154) set it to CI's hundred beside
/// `ANANKE_SEEDS=1000`, so the premerge's thousand is the current phase's, and a released
/// phase's assertion gated `>= 1000` runs in the nightly tier alone, which sets nothing
/// and sweeps every test at ten thousand. The gate and CI set nothing either, so their
/// twenty and hundred are unchanged.
///
/// # Panics
///
/// Panics if the selected count is not an unsigned 64-bit integer.
// D-094: the released phases' sweeps at CI's hundred under the premerge.
#[must_use]
pub fn released_seeds() -> u64 {
    configured_seeds("ANANKE_RELEASED_SEEDS").unwrap_or_else(seeds)
}

/// How many seeds the nightly's deep-levels run sweeps: `ANANKE_DEEP_SEEDS`, 0 when
/// unset, which skips the run. Set only by the nightly.
///
/// # Panics
///
/// Panics if the configured count is not an unsigned 64-bit integer.
#[must_use]
pub fn deep_seeds() -> u64 {
    configured_seeds("ANANKE_DEEP_SEEDS").unwrap_or(0)
}

fn configured_seeds(name: &str) -> Option<u64> {
    std::env::var_os(name).map(|value| parse_seed_count(name, &value))
}

fn parse_seed_count(name: &str, value: &std::ffi::OsStr) -> u64 {
    value
        .to_str()
        .and_then(|value| value.parse().ok())
        .unwrap_or_else(|| {
            panic!("invalid {name}={value:?}: expected an unsigned 64-bit seed count")
        })
}

/// Writes a moirae trace to `out/<name>.jsonl` under the crate directory, replacing
/// any previous one, so a mismatch or a failing seed leaves the bytes on disk to open
/// in the studio or upload from CI.
pub fn write_trace(name: &str, jsonl: &str) {
    let path = format!("out/{name}.jsonl");
    let jsonl = jsonl.to_owned();
    RealEnv::run(|env| async move {
        let fs = env.fs();
        fs.create_dir_all(Path::new("out"))
            .await
            .expect("out/ can be created");
        let file = fs
            .open(
                Path::new(&path),
                OpenOptions::new().write(true).create(true).truncate(true),
            )
            .await
            .expect("the trace file can be opened");
        file.write_at(0, Bytes::from(jsonl))
            .await
            .expect("the trace can be written");
        file.sync().await.expect("the trace can be synced");
    });
}

/// How many times this process has used each name of a panic trace (D-198). Only a failed
/// sweep reads or changes it, so no simulation depends on it.
static PANIC_TRACES: Mutex<BTreeMap<String, u64>> = Mutex::new(BTreeMap::new());

/// Writes the trace of a panicking input to `out/<name>.jsonl` and returns that path
/// (D-198).
///
/// It replaces a file that an earlier run left there, as [`write_trace`] does, so a second
/// failing run in one checkout prints the path the first one printed. A test can also reach
/// one call site several times, which gives one name several times in a process. From the
/// second time on the name takes a suffix, so no trace of this run replaces another.
fn write_panic_trace(name: &str, jsonl: String) -> std::io::Result<String> {
    let earlier = {
        let mut used = tally(&PANIC_TRACES);
        let count = used.entry(name.to_owned()).or_default();
        *count += 1;
        *count - 1
    };
    let path = match earlier {
        0 => format!("out/{name}.jsonl"),
        _ => format!("out/{name}-{earlier}.jsonl"),
    };
    RealEnv::run(|env| async move {
        let fs = env.fs();
        fs.create_dir_all(Path::new("out")).await?;
        let file = fs
            .open(
                Path::new(&path),
                OpenOptions::new().write(true).create(true).truncate(true),
            )
            .await?;
        let written = async {
            file.write_at(0, Bytes::from(jsonl)).await?;
            file.sync().await
        }
        .await;
        if let Err(error) = written {
            // The line says there is no trace, so half of one must not stay behind.
            let _ = fs.remove_file(Path::new(&path)).await;
            return Err(error);
        }
        Ok(path)
    })
}

#[cfg(test)]
mod tests {
    use super::{deep_seeds, parse_seed_count, released_seeds, seeds};
    use std::ffi::OsStr;

    #[test]
    fn seed_counts_keep_the_full_unsigned_range() {
        for (text, count) in [
            ("0", 0),
            ("+20", 20),
            ("00100", 100),
            ("18446744073709551615", u64::MAX),
        ] {
            assert_eq!(parse_seed_count("ANANKE_SEEDS", OsStr::new(text)), count);
        }
    }

    #[test]
    fn malformed_seed_counts_name_the_setting_instead_of_selecting_another_tier() {
        for text in [
            "",
            "-1",
            " 20",
            "20 ",
            "1_000",
            "1000x",
            "18446744073709551616",
        ] {
            let panic =
                std::panic::catch_unwind(|| parse_seed_count("ANANKE_SEEDS", OsStr::new(text)))
                    .expect_err("an invalid count must stop the sweep");
            let message = panic
                .downcast_ref::<String>()
                .expect("a diagnostic with the setting");
            assert!(
                message.contains(&format!("ANANKE_SEEDS={text:?}")),
                "{message}"
            );
        }
    }

    #[cfg(unix)]
    #[test]
    #[should_panic(expected = "invalid ANANKE_DEEP_SEEDS=")]
    fn a_non_unicode_seed_count_cannot_disable_the_deep_sweep() {
        use std::os::unix::ffi::OsStrExt;
        parse_seed_count("ANANKE_DEEP_SEEDS", OsStr::from_bytes(b"\xff"));
    }

    /// The tests above call the parser. This one calls each getter, in a process of its own
    /// because the environment is the whole process's. The child always fails. It must fail
    /// with the parser's message, and not because the getter returned some other count.
    #[test]
    fn every_getter_refuses_a_malformed_count() {
        const CASE: &str = "ANANKE_TEST_SEED_SETTING";
        const SETTINGS: [&str; 3] = ["ANANKE_SEEDS", "ANANKE_RELEASED_SEEDS", "ANANKE_DEEP_SEEDS"];
        if let Ok(setting) = std::env::var(CASE) {
            let count = match setting.as_str() {
                "ANANKE_SEEDS" => seeds(),
                "ANANKE_RELEASED_SEEDS" => released_seeds(),
                "ANANKE_DEEP_SEEDS" => deep_seeds(),
                _ => panic!("no getter reads {setting}"),
            };
            panic!("a malformed {setting} selected {count} seeds");
        }
        for setting in SETTINGS {
            let mut child = std::process::Command::new(std::env::current_exe().unwrap());
            child.args([
                "--exact",
                "tests::every_getter_refuses_a_malformed_count",
                "--nocapture",
            ]);
            for other in SETTINGS {
                child.env_remove(other);
            }
            let output = child
                .env(CASE, setting)
                .env(setting, "20x")
                .output()
                .unwrap();
            let err = String::from_utf8(output.stderr).unwrap();
            assert!(!output.status.success(), "{err}");
            assert!(err.contains(&format!("invalid {setting}=\"20x\"")), "{err}");
        }
    }
}

/// Probe, never merged: the first seed of a case.
pub const PROBE_FROM: u64 = 1000;

/// Probe, never merged: what one run says of its installs.
#[allow(missing_docs)]
pub struct Probed {
    pub seed: u64,
    pub judged: ananke_shard::invariants::Judged,
    /// Live installs, those in whose hold the old core's queue applied an entry at or below the
    /// snapshot, and those in whose hold it applied one past it.
    pub live: usize,
    pub below: usize,
    pub past: usize,
    pub verdict: Result<(), String>,
    pub wrong: Option<String>,
    pub lines: Vec<String>,
}

/// Probe, never merged.
#[must_use]
pub fn probe(seed: u64, records: &[TraceRecord], verdict: Result<(), String>) -> Probed {
    use ananke_env::TraceEvent;
    use ananke_shard::invariants::{self, Fold};
    let mut probed = Probed {
        seed,
        judged: invariants::judged(records),
        live: 0,
        below: 0,
        past: 0,
        verdict,
        wrong: invariants::folded(records)
            .verdict_of(Fold::InstalledState)
            .err(),
        lines: Vec::new(),
    };
    for (n, record) in records.iter().enumerate() {
        let TraceEvent::RaftSnapshot {
            range,
            last_index,
            taken: false,
            ..
        } = &record.event
        else {
            continue;
        };
        if record.decided >= record.at {
            continue;
        }
        probed.live += 1;
        let inside: Vec<u64> = records[..n]
            .iter()
            .rev()
            .take_while(|earlier| earlier.at > record.decided)
            .filter(|earlier| earlier.node == record.node)
            .filter_map(|earlier| match &earlier.event {
                TraceEvent::RaftApply {
                    range: of, index, ..
                } if of == range => Some(*index),
                _ => None,
            })
            .collect();
        probed.below += usize::from(inside.iter().any(|index| index <= last_index));
        probed.past += usize::from(inside.iter().any(|index| index > last_index));
    }
    if let Some(words) = &probed.wrong {
        let number = |after: &str| -> u64 {
            let rest = words
                .find(after)
                .map_or("", |at| &words[at + after.len()..]);
            let digits: String = rest.chars().take_while(char::is_ascii_digit).collect();
            digits.parse().unwrap_or(0)
        };
        let (node, range, index) = (number("node "), number(" range "), number(" at index "));
        let end = records.iter().position(|record| {
            matches!(&record.event, TraceEvent::RaftSnapshotState { server, range: r, last_index, .. }
                if (*server, *r, *last_index) == (node, range, index))
        });
        let end = end.unwrap_or(records.len() - 1);
        let from = records[end].at.as_nanos().saturating_sub(400_000_000);
        for (n, record) in records.iter().enumerate().take(end + 40) {
            if record.at.as_nanos() < from
                || record.node.map(|of| u64::from(of.get())) != Some(node)
            {
                continue;
            }
            let text = format!("{:?}", record.event);
            let of_the_range = text.contains(&format!("range: {range},"));
            if text.starts_with("SpanInstalled")
                || text.starts_with("NodeCrashed")
                || of_the_range && !text.starts_with("RaftSend") && !text.starts_with("RaftReceive")
            {
                probed.lines.push(format!(
                    "seed {seed} AT {n} decided {:.6} at {:.6} n{node} {}",
                    record.decided.as_nanos() as f64 / 1e9,
                    record.at.as_nanos() as f64 / 1e9,
                    text.chars().take(330).collect::<String>()
                ));
            }
        }
    }
    probed
}

/// Probe, never merged.
pub fn probe_print(what: &str, seen: &[Probed]) {
    let mut judged = ananke_shard::invariants::Judged::default();
    let (mut live, mut below, mut past) = (0, 0, 0);
    for one in seen {
        judged += one.judged;
        live += one.live;
        below += one.below;
        past += one.past;
        if let Err(why) = &one.verdict {
            println!("WIDE {what} seed {} FAILS: {why}", one.seed);
        }
        if let Some(why) = &one.wrong {
            println!("WIDE {what} seed {} WRONG: {why}", one.seed);
        }
        for line in &one.lines {
            println!("WIDE {what} {line}");
        }
    }
    let first = seen.first().map_or(0, |one| one.seed);
    println!(
        "WIDE {what}: {} seeds from {first}, {} fail; {live} live installs, {below} with an entry \
         at or below the snapshot applied inside the hold, {past} with one past it; {judged}",
        seen.len(),
        seen.iter().filter(|one| one.verdict.is_err()).count(),
    );
}
