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

pub mod answers;
pub mod balance;
pub mod collection;
pub mod cores;
pub mod echo;
pub mod engine;
pub mod far_behind;
pub mod folds;
pub mod install;
pub mod lean;
pub mod lease;
pub mod left_out;
pub mod lin;
pub mod membership;
pub mod merge;
pub mod r#move;
pub mod parallel;
#[cfg(test)]
mod profile;
pub mod quorum;
pub mod raft;
pub mod ranges;
pub mod reseed;
pub mod reseed_cut_short;
pub mod resets;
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
/// was found on, record for record. A run of one group takes these and [`RANGES_AS_FOUND`], for
/// its client: [`raft::run_as_found`] is that run. A decision that moves schedules, and whose old
/// behaviour is a variant of the cores, adds that variant here. This is the one place:
/// `sim/tests/node.rs` and `sim/tests/shard.rs` read it.
// D-212, D-213, D-215, D-219, D-226, D-231, D-245, D-250, D-254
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
    Variant::LateTicksAfterMessages,
    Variant::AnswerToAnEarlierTermCounts,
    // D-219
    Variant::DeposedLeaderStandsAtOnce,
    // D-226
    Variant::StreamOfNoTake,
    // D-231
    Variant::ConfirmedReadWaitsForSuccess,
    Variant::JointEntryBesideAnOpenFence,
    Variant::LostStoreEndsTheOpenRound,
    // D-245
    Variant::SilentServerHoldsTheChange,
    // D-250
    Variant::TakesWhileItStreams,
    Variant::WritesDuringAHandOver,
    // D-254
    Variant::StreamBeginsAnywhere,
];

/// The cores' set of a pin's run as its seed was found: `variants` with [`RAFT_AS_FOUND`] on as
/// well. The node set of such a run is the test files' own `as_found` (D-195). This set alone does
/// not make a run of one group the one its seed was found on, for the client has a set of its own:
/// such a pin calls [`raft::run_as_found`].
// D-212, D-213, D-215, D-226, D-231, D-245, D-249, D-250, D-254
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
// D-212, D-217, D-220, D-225, D-226, D-238
pub const NODE_AS_FOUND: &[NodeVariant] = &[
    // D-212
    NodeVariant::UnfinishedReseedOpened,
    // D-217
    NodeVariant::SweepReadsTheRecordFirst,
    // D-220
    NodeVariant::JobsRunInsideTheSwitch,
    // D-225
    NodeVariant::ReseedMakesUserRanges,
    // D-226
    NodeVariant::StreamOfNoTake,
    // D-238
    NodeVariant::StuckSlotIsKept,
    // D-NNN
    NodeVariant::StreamOfOneOffice,
];

/// The node set of a pin's run as its seed was found: `node` with [`NODE_AS_FOUND`] on as well.
// D-212, D-217, D-220, D-225, D-226, D-238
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
// D-209, D-210, D-211, D-214, D-223, D-251, D-255, D-262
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
    // D-223
    RangeVariant::EntryLeavesOutAddresses,
    // D-249
    RangeVariant::ClientTakesAnyRefusal,
    RangeVariant::SpanBeforeRecord,
    // D-251
    RangeVariant::PlaceholderNeverVotes,
    // D-255
    RangeVariant::ReplicaInTheWayWaits,
    // D-262
    RangeVariant::OpenSplitsUnnamed,
];

/// The range set of a run as its seed or its rate was found: `range` with [`RANGES_AS_FOUND`] on
/// as well. The node set of such a run is [`node_as_found`], and the test files' own `as_found`
/// (D-195). The simulator's client reads this set too, on a node and on one group.
// D-209, D-210, D-211, D-214, D-223, D-249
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
    use super::{deep_seeds, parse_seed_count, raft_checks, released_seeds, seeds};
    use std::ffi::OsStr;

    use ananke_env::sim::TraceRecord;
    use ananke_env::{Instant, NodeId, TraceEvent};
    use ananke_raft::core::{Variant, Variants};
    use ananke_raft::node::SINGLE_GROUP;

    const GROUP: u64 = SINGLE_GROUP;

    /// A run by hand: what each of these servers traced, in this order.
    fn records(events: Vec<(u32, TraceEvent)>) -> Vec<TraceRecord> {
        let at = Instant::from_nanos(1);
        let record = |(server, event)| TraceRecord {
            at,
            decided: at,
            node: Some(NodeId::new(server)),
            event,
        };
        events.into_iter().map(record).collect()
    }

    /// Server 3 finds that its store lost state, and refuses it.
    fn lost() -> TraceEvent {
        TraceEvent::RaftRefused {
            server: 3,
            reason: "a table the manifest names is gone".to_owned(),
        }
    }

    /// Every scenario asks its run which stores hold an entry that a leader commits. Only a run
    /// of the leader before D-212 is asked which servers do. Here leader 1 commits entry 2 with
    /// server 3, which holds it in the store that its re-seed built, and nothing of after the
    /// loss was committed without server 3 before.
    // D-212
    #[test]
    fn a_run_is_asked_which_stores_hold_a_commit_unless_its_leader_counts_servers() {
        let append = |server: u32, index: u64| {
            let entry = TraceEvent::RaftAppend {
                server: u64::from(server),
                range: GROUP,
                index,
                entry_term: 1,
                hash: index,
            };
            (server, entry)
        };
        let commit = |index: u64| {
            let commit = TraceEvent::RaftCommit {
                server: 1,
                range: GROUP,
                term: 1,
                index,
            };
            (1, commit)
        };
        let leads = TraceEvent::RaftLeader {
            server: 1,
            range: GROUP,
            term: 1,
            last_index: 0,
        };
        let mut events = vec![(1, leads), append(1, 1), append(3, 1), commit(1)];
        events.extend([(3, lost()), append(3, 1), append(1, 2), append(3, 2)]);
        let correct = Variants::default();
        raft_checks(&records(events.clone()), 3, correct).unwrap();
        events.push(commit(2));
        let run = records(events);
        let why = raft_checks(&run, 3, correct).unwrap_err();
        assert!(
            why.starts_with("commit majority: leader 1 committed index 2 of group"),
            "{why}"
        );
        let before = Variants::of(&[Variant::ReseededCountsAtOnce]);
        raft_checks(&run, 3, before).unwrap();
    }

    /// Every scenario asks its run that no store is told twice that its loss is settled.
    // D-212
    #[test]
    fn a_run_is_asked_that_no_store_is_told_twice() {
        let told = |term: u64| {
            let settled = TraceEvent::RaftReseedSettled {
                server: 3,
                range: GROUP,
                term,
            };
            (3, settled)
        };
        let two_stores = records(vec![(3, lost()), told(1), (3, lost()), told(1)]);
        raft_checks(&two_stores, 3, Variants::default()).unwrap();
        let one_store = records(vec![(3, lost()), told(1), told(4)]);
        let why = raft_checks(&one_store, 3, Variants::default()).unwrap_err();
        assert!(
            why.starts_with("a lost store: server 3 was told in term 1"),
            "{why}"
        );
    }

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
