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
use ananke_raft::core::{Variant, Variants};
use ananke_raft::invariants::{self, Checker, Traced};
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_shard::variant::{NodeVariant, NodeVariants};
use bytes::Bytes;

pub mod collection;
pub mod cores;
pub mod echo;
pub mod engine;
pub mod far_behind;
pub mod folds;
pub mod install;
pub mod lease;
pub mod left_out;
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
pub mod reseed_cut_short;
pub mod returning;
pub mod shard;
pub mod split;
pub mod switch;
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

/// `checker` as it asks a run whose cores carry `variants`. A leader of
/// [`Variant::ReseededCountsAtOnce`] is the leader before D-212: it counts a re-seeded
/// follower at once, and commits through one on many seeds. Such a run shows the server as it
/// was, for a pin that was found on it or for the pair of a new rule, so it is asked what was
/// asked of it then ([`Checker::counting_servers`]). Every other run is asked which store
/// holds an entry.
// D-212
#[must_use]
pub fn judging(checker: Checker, variants: Variants) -> Checker {
    if variants.contains(Variant::ReseededCountsAtOnce) {
        checker.counting_servers()
    } else {
        checker
    }
}

/// Checks 1 to 4 and the commit check over a whole run of a cluster of `servers`, whose cores
/// carry `variants` ([`judging`]), and that no store is told twice that its loss is settled.
///
/// # Errors
///
/// The first violation, as [`Checker::verdict`] orders them, and the last of these after it.
// D-212
pub fn raft_checks(
    records: &[TraceRecord],
    servers: u64,
    variants: Variants,
) -> Result<(), String> {
    let servers = usize::try_from(servers).expect("small");
    let mut checker = judging(Checker::new(servers), variants);
    checker.extend(traced(records));
    checker.verdict()?;
    invariants::settled_once(traced(records))
}

/// The cores' variants that keep a server as it was before the decisions that moved the sweeps'
/// schedules, for the pins whose seeds were found before them ([`raft_as_found`]). With all of
/// them on, and [`NODE_AS_FOUND`] and [`RANGES_AS_FOUND`] on a node, a run is the one its seed
/// was found on, record for record. A decision that moves schedules, and whose old behaviour is
/// a variant of the cores, adds that variant here. This is the one place: `sim/tests/node.rs`
/// and `sim/tests/shard.rs` read it.
// D-212, D-213, D-215, D-219
pub const RAFT_AS_FOUND: &[Variant] = &[
    // D-212
    Variant::ReseededCountsAtOnce,
    // D-213
    Variant::LeftOutNeverStands,
    Variant::SilentServerKeepsItsLeader,
    // D-215
    Variant::LeaseOutlivesHandOver,
    Variant::HandOverMarkKept,
    Variant::PromiseForgottenAtStart,
    Variant::PromiseForgottenAtAnswer,
    // D-219
    Variant::DeposedLeaderStandsAtOnce,
];

/// The cores' set of a pin's run as its seed was found: `variants` with [`RAFT_AS_FOUND`] on as
/// well. The node set of such a run is the test files' own `as_found` (D-195).
// D-212, D-213, D-215
#[must_use]
pub fn raft_as_found(variants: impl Into<Variants>) -> Variants {
    RAFT_AS_FOUND
        .iter()
        .fold(variants.into(), |set, variant| set.with(*variant))
}

/// The node's variants that keep it as it was before the decisions that moved the sweeps'
/// schedules, for the pins whose seeds were found before them ([`node_as_found`]). A decision
/// that moves schedules, and whose old behaviour is a variant of the node, adds that variant
/// here. This is the one place: `sim/tests/node.rs` and `sim/tests/shard.rs` read it. A
/// client's request for a range that the node holds no replica of has its own place, the test
/// files' `as_found` (D-195).
// D-212, D-217, D-220
pub const NODE_AS_FOUND: &[NodeVariant] = &[
    // D-212
    NodeVariant::UnfinishedReseedOpened,
    // D-217
    NodeVariant::SweepReadsTheRecordFirst,
    // D-220
    NodeVariant::JobsRunInsideTheSwitch,
];

/// The node set of a pin's run as its seed was found: `node` with [`NODE_AS_FOUND`] on as well.
// D-212, D-217, D-220
#[must_use]
pub fn node_as_found(node: NodeVariants) -> NodeVariants {
    NODE_AS_FOUND
        .iter()
        .fold(node, |set, variant| set.with(*variant))
}

/// The range layer's variants that keep a node as it was before the decisions that moved the
/// sweeps' schedules, for the tests whose seeds or rates were found before them
/// ([`ranges_as_found`]). A decision that moves schedules, and whose old behaviour is a variant
/// of the range layer, adds that variant here. This is the one place.
// D-209, D-210, D-211, D-214
pub const RANGES_AS_FOUND: &[RangeVariant] = &[
    // D-210
    RangeVariant::AppliedCopyDropped,
    // D-209
    RangeVariant::MetaHintOutlivesItsLeader,
    RangeVariant::RefillTurnMovesTwice,
    // D-211
    RangeVariant::LeaseAnswersACollector,
    RangeVariant::ReturnsBelowRemoval,
    RangeVariant::ReturnsInTheStreamsTerm,
    // D-214
    RangeVariant::SplitIgnoresHeldRightHalf,
];

/// The range set of a run as its seed or its rate was found: `range` with [`RANGES_AS_FOUND`] on
/// as well. The node set of such a run is [`node_as_found`], and the test files' own `as_found`
/// (D-195).
// D-209, D-210, D-211, D-214
#[must_use]
pub fn ranges_as_found(range: RangeVariants) -> RangeVariants {
    RANGES_AS_FOUND
        .iter()
        .fold(range, |range, variant| range.with(*variant))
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
