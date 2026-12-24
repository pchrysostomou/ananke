//! Temporary, never committed: digests of the runs of one tree, for the proof that a joined tree is its parts.
//!
//! `PROOF config family seed records kept raw raw-kept text text-kept still removed removals counts`: how many
//! records the run has, how many stand without the events of LATER, and hashes over the text of the
//! records: all as they are, those kept as they are, then both again without what D-211 only adds to an
//! event's text, then those kept without `RangeRemoved` too (D-167 moved that record). `removals` is a hash
//! of what the `RangeRemoved` records say, without their times. `counts` names each event of LATER that
//! the run has. A run that ends in an error or a panic prints `ERR` or `PANIC` with a hash of its words.
use std::collections::BTreeMap;
use std::collections::hash_map::DefaultHasher;
use std::fmt::Write as _;
use std::hash::Hasher as _;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_raft::core::Variants;
use ananke_raft::forced;
use ananke_shard::range_variant::{RangeVariants, forced_range};
use ananke_shard::variant::{NodeVariants, forced_node};
use ananke_sim::raft::Cluster;
use ananke_storage::Variant as WalVariant;
use ananke_sim::ranges::placeholder;
use ananke_sim::{echo, engine, install, membership, r#move, quorum, raft, ranges, reseed, shard, split, sweep, wal};

/// The events that one side of a comparison may not have, and that only say more.
const LATER: [&str; 9] = [
    "RangeCollectionHeld",
    "RangeCollectionReleased",
    "RaftSwitchWaited",
    "NodePaused",
    "NodeResumed",
    "DiskDelaySet",
    "ClockStarted",
    "FramesHeld",
    "FramesReleased",
];
/// Events that are counted beside those, and left out of no hash.
const SAID: [&str; 4] = [
    "RaftFenced",
    "RaftReseedSettled",
    "RangeCollectionAnswered",
    "RangeCollectionRefused",
];

type Ran = Result<Vec<TraceRecord>, String>;

fn without(text: &mut String, from: &str, to: impl Fn(&str) -> usize) {
    if let Some(start) = text.find(from) {
        let end = start + to(&text[start..]);
        text.replace_range(start..end, "");
    }
}

/// Takes out of a record's text what D-211 only adds to it.
fn normal(text: &mut String) {
    without(text, ", departed: [", |rest| {
        rest.find(']').expect("a list ends") + 1
    });
    if text.contains("RangeRemoved {") {
        without(text, ", kept: ", |rest| {
            rest.rfind(" } }").expect("a record ends")
        });
    }
    let mut from = 0;
    while let Some(at) = text[from..].find("-dynamic-r") {
        let number = from + at + "-dynamic-r".len();
        let end = text[number..]
            .find(|c: char| !c.is_ascii_digit())
            .map_or(text.len(), |n| number + n);
        if text[end..].starts_with("-g") {
            let quote = text[end..].find('"').map_or(text.len(), |n| end + n);
            text.replace_range(end..quote, "");
        }
        from = end;
    }
}

fn hashed(text: &str) -> u64 {
    let mut hash = DefaultHasher::new();
    hash.write(text.as_bytes());
    hash.finish()
}

fn digest(records: &[TraceRecord]) -> String {
    let mut hashes: [DefaultHasher; 6] = std::array::from_fn(|_| DefaultHasher::new());
    let mut counts: BTreeMap<&str, u64> = BTreeMap::new();
    let (mut kept, mut removed) = (0u64, 0u64);
    let mut text = String::new();
    for record in records {
        text.clear();
        write!(text, "{record:?}").expect("a string takes it");
        let at = text.find("event: ").expect("a record has an event") + "event: ".len();
        let long = text[at..]
            .find(|c: char| !c.is_ascii_alphanumeric())
            .unwrap_or(text.len() - at);
        let name = &text[at..at + long];
        let later = LATER.iter().find(|n| **n == name).copied();
        let said = SAID.iter().find(|n| **n == name).copied();
        let removal = name == "RangeRemoved";
        if let Some(name) = later.or(said) {
            *counts.entry(name).or_default() += 1;
        }
        hashes[0].write(text.as_bytes());
        if later.is_none() {
            kept += 1;
            hashes[1].write(text.as_bytes());
        }
        normal(&mut text);
        hashes[2].write(text.as_bytes());
        if later.is_none() {
            hashes[3].write(text.as_bytes());
            if removal {
                removed += 1;
                let at = text.find("node: ").expect("a record has a node");
                hashes[5].write(text[at..].as_bytes());
            } else {
                hashes[4].write(text.as_bytes());
            }
        }
    }
    let [raw, raw_kept, all, all_kept, still, removals] = hashes.map(|hash| hash.finish());
    let counts: Vec<String> = counts.iter().map(|(n, c)| format!("{n}={c}")).collect();
    let counts = if counts.is_empty() { "-".to_owned() } else { counts.join(";") };
    format!(
        "{} {kept} {raw:016x} {raw_kept:016x} {all:016x} {all_kept:016x} {still:016x} {removed} {removals:016x} {counts}",
        records.len()
    )
}

/// What a run gave, a panic among it.
fn caught(run: impl FnOnce() -> Ran) -> Result<Vec<TraceRecord>, String> {
    match catch_unwind(AssertUnwindSafe(run)) {
        Ok(Ok(records)) => Ok(records),
        Ok(Err(why)) => Err(format!("ERR {}", why.replace('\n', " "))),
        Err(panic) => {
            let why = panic
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| panic.downcast_ref::<&str>().map(|s| (*s).to_owned()))
                .unwrap_or_default();
            Err(format!("PANIC {}", why.replace('\n', " ")))
        }
    }
}

/// The runs of one family that are printed whole instead: `config family seed`.
fn whole(config: &str, family: &str, seed: u64) -> bool {
    WHOLE.iter().any(|(c, f, s)| *c == config && *f == family && *s == seed)
}

/// Prints a run's records, packed: `WHOLE config family seed part text`.
fn show(config: &str, family: &str, seed: u64, ran: &Ran) {
    use std::io::Write as _;
    let mut text = String::new();
    match ran {
        Ok(records) => {
            for record in records {
                writeln!(text, "{record:?}").expect("a string takes it");
            }
        }
        Err(why) => text.push_str(why),
    }
    let name = std::env::temp_dir().join(format!("{config}-{family}-{seed}"));
    std::fs::File::create(&name).and_then(|mut file| file.write_all(text.as_bytes())).expect("a file");
    let packed = std::process::Command::new("sh")
        .args(["-c", "xz -6 -T1 -c \"$1\" | base64 -w 4000", "sh"])
        .arg(&name)
        .output()
        .expect("xz runs");
    let packed = String::from_utf8(packed.stdout).expect("base64");
    let mut out = String::new();
    for (part, line) in packed.lines().enumerate() {
        writeln!(out, "WHOLE {config} {family} {seed} {part} {line}").expect("a string takes it");
    }
    print!("{out}");
}

fn go(config: &str, family: &str, count: u64, run: impl Fn(u64) -> Ran + Sync + Send) {
    if !WHOLE.is_empty() {
        let wanted: Vec<u64> = (0..count).filter(|seed| whole(config, family, *seed)).collect();
        sweep(wanted.len() as u64, |at| {
            let seed = wanted[usize::try_from(at).expect("small")];
            show(config, family, seed, &caught(|| run(seed)));
        });
        return;
    }
    let lines = sweep(count, |seed| {
        let said = match caught(|| run(seed)) {
            Ok(records) => digest(&records),
            Err(why) => {
                let (kind, words) = why.split_once(' ').expect("a kind and its words");
                format!("{kind} {:016x} {}", hashed(words), words.chars().take(120).collect::<String>())
            }
        };
        format!("PROOF {config} {family} {seed} {said}")
    });
    println!("{}", lines.join("\n"));
}

type Sets = (Variants, NodeVariants, RangeVariants);

/// Turns the parts of `off` off in every core and node, and gives the sets that say the same to a scenario.
fn sets(off: u64) -> Sets {
    forced::set(off);
    (
        forced::raft(Variants::default()),
        forced_node(NodeVariants::correct()),
        forced_range(RangeVariants::correct()),
    )
}

/// The four long sweeps and the storage's.
fn first(name: &str, off: u64) {
    let (v, n, r) = sets(off);
    go(name, "raft", 1000, |seed| Ok(raft::run(seed, v).records));
    go(name, "membership-1", 1000, |seed| Ok(membership::run(seed, v).records));
    go(name, "quorum-1", 200, |seed| Ok(quorum::run(seed, v, quorum::Half::Open).records));
    go(name, "quorum-1-blocked", 200, |seed| {
        Ok(quorum::run(seed, v, quorum::Half::Blocked).records)
    });
    go(name, "shard", 1000, |seed| Ok(shard::run_of(seed, v, n, r).records().to_vec()));
    go(name, "node", 1000, |seed| Ok(raft::run_on_the_node(seed, v, n, r).records));
    go(name, "membership", 1000, |seed| {
        Ok(membership::run_on_node(Cluster::Node, seed, v, n, r).records)
    });
    go(name, "echo", 100, |seed| Ok(echo::run(seed, echo::Variant::Correct).records));
    go(name, "engine", 100, |seed| Ok(engine::run(seed, engine::Variant::Correct).records));
    go(name, "wal", 100, |seed| Ok(wal::run(seed, WalVariant::Correct).records));
}

/// The scenarios that main has beside them.
fn second(name: &str, off: u64) {
    let (v, n, r) = sets(off);
    go(name, "ranges", 1000, |seed| Ok(ranges::run(seed, v, n).records().to_vec()));
    go(name, "split", 1000, |seed| Ok(split::run(seed, r).records));
    go(name, "overlap", 300, |seed| Ok(split::run_overlap(seed, r).records));
    go(name, "cut", 300, |seed| Ok(split::run_cut_from_the_start(seed).records));
    go(name, "late", 300, |seed| Ok(split::run_late_copy_with(seed, r, n).records));
    go(name, "reseed", 1000, |seed| Ok(reseed::run(seed, v, n).records));
    go(name, "after-split", 300, |seed| Ok(reseed::run_after_split_under(seed, n).records));
    go(name, "install", 1000, |seed| Ok(install::run(seed, v, n).records));
    go(name, "quorum", 300, |seed| Ok(quorum::node_run(seed, v, n).records));
    go(name, "move", 300, |seed| Ok(r#move::crash_stayer(seed, r).records));
    // Scenarios of main that no earlier comparison had.
    go(name, "joiner-reseed", 100, |seed| Ok(install::run_joiner_reseed(seed).records));
    go(name, "quorum-1-sweeps-disk", 100, |seed| {
        Ok(quorum::run_on(seed, v, quorum::Half::Open, quorum::Disk::Sweep).records)
    });
    go(name, "alone", 20, |seed| Ok(ranges::alone(seed, Duration::from_millis(600))));
    go(name, "asking", 50, |seed| Ok(ranges::asking_for_snapshots(seed, 12).records().to_vec()));
    let held = Duration::from_secs(3);
    go(name, "refused-whole", 50, |seed| Ok(ranges::refused_whole(seed, held, n, r)));
    go(name, "refused-restarted", 50, |seed| Ok(ranges::refused_whole_restarted(seed, held, n, r).0));
    for (arm, said) in [
        (placeholder::Arm::Correct, "placeholder"),
        (placeholder::Arm::Configured, "placeholder-configured"),
        (placeholder::Arm::Dropped, "placeholder-dropped"),
    ] {
        go(name, said, 30, |seed| Ok(placeholder::cut(seed, arm)?.records));
    }
    go(name, "lost-voter", 30, |seed| Ok(placeholder::lost_voter(seed, n)?.records));
    go(name, "three-streams", 30, |seed| Ok(placeholder::three_streams(seed, n)?.records));
    go(name, "reseed-again", 100, |seed| Ok(reseed::run_restarted_again(seed, v, n).records));
    go(name, "split-after-reseed", 100, |seed| Ok(reseed::run_split_after_reseed(seed, n).records));
    go(name, "split-replayed", 100, |seed| {
        Ok(reseed::run_split_of_a_replayed_range(seed, n).records)
    });
    go(name, "unconfirmable", 100, |seed| Ok(reseed::run_unconfirmable_reads(seed, v).records));
    go(name, "unconfirmable-stalled", 100, |seed| {
        Ok(reseed::run_unconfirmable_reads_stalled(seed).records)
    });
    go(name, "shard-to-the-end", 100, |seed| {
        Ok(shard::run_to_the_end(seed, v, n, r).records().to_vec())
    });
    go(name, "resplit", 100, |seed| Ok(split::run_overlap_resplit(seed, n).records));
    for (case, said) in [
        (split::ClientCase::HintOnNoReplica, "hint"),
        (split::ClientCase::AfterSplit, "after-split"),
        (split::ClientCase::LookupPastNoReplica, "lookup"),
        (split::ClientCase::EveryServerRefuses, "every-server"),
    ] {
        for (net, over) in [
            (split::ClientNet::Lossless, "lossless"),
            (split::ClientNet::Lossy, "lossy"),
            (split::ClientNet::Duplicating, "duplicating"),
        ] {
            go(name, &format!("unheld-{said}-{over}"), 10, |seed| {
                Ok(split::run_unheld_client(seed, (r, n), case, net).records)
            });
        }
    }
    go(name, "unheld-copy", 30, |seed| Ok(split::run_unheld_copy(seed, (r, n)).records));
    go(name, "unheld-late-duplicate", 30, |seed| {
        Ok(split::run_unheld_late_duplicate(seed, (r, n)).records)
    });
}

/// The scenarios that a part of the join brought, for the parts in `with`.
#[allow(unused_variables)]
fn own(name: &str, off: u64, with: &[&str]) {
    let (v, n, r) = sets(off);
    if with.contains(&"collection") {
        for shape in ananke_sim::collection::Shape::ALL {
            go(name, shape.name(), 100, |seed| Ok(ananke_sim::collection::run(seed, shape, r).records));
        }
        go(name, "left", 100, |seed| Ok(ranges::left::split_after(seed, r)?.records));
        let rules = ananke_sim::returning::Rules::CORRECT;
        let walks = sweep(3000, |seed| {
            format!("SAYS {name} walk {seed} {:016x}", hashed(&format!("{:?}", ananke_sim::returning::walk(seed, rules))))
        });
        println!("{}", walks.join("\n"));
    }
    if with.contains(&"held") {
        use ananke_sim::ranges::held::{Case, beside};
        for (case, said) in [
            (Case::Voter, "held-voter"),
            (Case::Restarted, "held-restarted"),
            (Case::Twice, "held-twice"),
            (Case::NonVoter, "held-non-voter"),
            (Case::Part, "held-part"),
            (Case::NonVoterPart, "held-non-voter-part"),
        ] {
            go(name, said, 40, |seed| Ok(beside(seed, case, r)?.records));
        }
    }
    if with.contains(&"lease") {
        use ananke_sim::lease;
        for (cluster, on) in [(Cluster::OneGroup, "1"), (Cluster::Node, "node")] {
            go(name, &format!("lease-hand-over-{on}"), 100, |seed| {
                Ok(lease::hand_over(cluster, seed, v).checked.records)
            });
            go(name, &format!("lease-lost-hand-over-{on}"), 100, |seed| {
                Ok(lease::lost_hand_over(cluster, seed, v).checked.records)
            });
            go(name, &format!("lease-restart-{on}"), 100, |seed| {
                Ok(lease::restart(cluster, seed, v).checked.records)
            });
        }
    }
    if with.contains(&"ticks") {
        use ananke_sim::lease;
        for (cluster, on) in [(Cluster::OneGroup, "1"), (Cluster::Node, "node")] {
            go(name, &format!("lease-first-append-{on}"), 100, |seed| {
                let report = lease::late_first_append(cluster, seed, v).ok_or("no such append")?;
                Ok(report.checked.records)
            });
            go(name, &format!("lease-late-still-{on}"), 100, |seed| {
                Ok(lease::late_voter(cluster, seed, v, lease::Late::StoodStill).checked.records)
            });
            go(name, &format!("lease-late-write-{on}"), 100, |seed| {
                Ok(lease::late_voter(cluster, seed, v, lease::Late::SlowWrite).checked.records)
            });
            go(name, &format!("lease-earlier-office-{on}"), 100, |seed| {
                Ok(lease::earlier_office(cluster, seed, v).checked.records)
            });
        }
    }
    if with.contains(&"left_out") {
        use ananke_sim::left_out;
        for (cluster, on) in [(Cluster::OneGroup, "1"), (Cluster::Node, "node")] {
            go(name, &format!("left-handed-over-{on}"), 100, |seed| {
                Ok(left_out::handed_over(cluster, seed, v).records)
            });
            go(name, &format!("left-unfinished-{on}"), 100, |seed| {
                Ok(left_out::unfinished(cluster, seed, v).records)
            });
            for (removal, said) in [
                (left_out::Removal::Applied, "applied"),
                (left_out::Removal::Committed, "committed"),
            ] {
                go(name, &format!("left-again-{said}-{on}"), 100, |seed| {
                    Ok(left_out::started_again(cluster, seed, v, removal).records)
                });
            }
        }
        let worlds = sweep(200, |seed| {
            format!("SAYS {name} worlds {seed} {:016x}", hashed(&format!("{:?}", left_out::worlds(seed, v))))
        });
        println!("{}", worlds.join("\n"));
    }
    if with.contains(&"fence") {
        use ananke_sim::{far_behind, reseed_cut_short};
        go(name, "quorum-1-early", 200, |seed| Ok(quorum::run(seed, v, quorum::Half::Early).records));
        go(name, "far-behind-loss-first", 100, |seed| {
            Ok(far_behind::run(seed, far_behind::Order::LossFirst).records)
        });
        go(name, "far-behind-away-first", 100, |seed| {
            Ok(far_behind::run(seed, far_behind::Order::AwayFirst).records)
        });
        go(name, "cut-short", 200, |seed| {
            Ok(reseed_cut_short::run(seed, reseed_cut_short::Crash::of(seed), n).records)
        });
    }
    if with.contains(&"collecting") {
        for (leaves, said) in [
            (r#move::collecting::Leaves::CutOff, "collecting-cut-off"),
            (r#move::collecting::Leaves::Connected, "collecting-connected"),
        ] {
            go(name, said, 200, |seed| Ok(r#move::collecting::crash_collecting(seed, leaves, r).records));
        }
    }
    if with.contains(&"queued") {
        go(name, "queued", 100, |seed| Ok(ranges::queued::queued(seed, n)?.records));
    }
}

const WHOLE: &[(&str, &str, u64)] = &[];

mod j0 {
    #[test]
    fn a() {
        super::first("j0", 2047);
    }
    #[test]
    fn b() {
        super::second("j0", 2047);
        super::own("j0", 2047, &[]);
    }
}

mod j1 {
    #[test]
    fn a() {
        super::first("j1", 2044);
    }
    #[test]
    fn b() {
        super::second("j1", 2044);
        super::own("j1", 2044, &[]);
    }
}

mod j2 {
    #[test]
    fn a() {
        super::first("j2", 1019);
    }
    #[test]
    fn b() {
        super::second("j2", 1019);
        super::own("j2", 1019, &["collection", "held"]);
    }
}

mod j2b {
    #[test]
    fn a() {
        super::first("j2b", 987);
    }
    #[test]
    fn b() {
        super::second("j2b", 987);
        super::own("j2b", 987, &["collection", "held"]);
    }
}

mod j3 {
    #[test]
    fn a() {
        super::first("j3", 2039);
    }
    #[test]
    fn b() {
        super::second("j3", 2039);
        super::own("j3", 2039, &["fence"]);
    }
}

mod j4 {
    #[test]
    fn a() {
        super::first("j4", 2031);
    }
    #[test]
    fn b() {
        super::second("j4", 2031);
        super::own("j4", 2031, &["left_out"]);
    }
}

mod j5 {
    #[test]
    fn a() {
        super::first("j5", 2015);
    }
    #[test]
    fn b() {
        super::second("j5", 2015);
        super::own("j5", 2015, &["held"]);
    }
}

mod j6 {
    #[test]
    fn a() {
        super::first("j6", 1983);
    }
    #[test]
    fn b() {
        super::second("j6", 1983);
        super::own("j6", 1983, &["lease"]);
    }
}

mod j7 {
    #[test]
    fn a() {
        super::first("j7", 1919);
    }
    #[test]
    fn b() {
        super::second("j7", 1919);
        super::own("j7", 1919, &["lease", "ticks"]);
    }
}

mod j7b {
    #[test]
    fn a() {
        super::first("j7b", 1855);
    }
    #[test]
    fn b() {
        super::second("j7b", 1855);
        super::own("j7b", 1855, &["lease", "ticks"]);
    }
}

mod j9 {
    #[test]
    fn a() {
        super::first("j9", 511);
    }
    #[test]
    fn b() {
        super::second("j9", 511);
        super::own("j9", 511, &["collection", "held", "queued"]);
    }
}

mod j9b {
    #[test]
    fn a() {
        super::first("j9b", 475);
    }
    #[test]
    fn b() {
        super::second("j9b", 475);
        super::own("j9b", 475, &["collection", "held", "queued"]);
    }
}

mod j10 {
    #[test]
    fn a() {
        super::first("j10", 1023);
    }
    #[test]
    fn b() {
        super::second("j10", 1023);
        super::own("j10", 1023, &["collection", "held", "collecting"]);
    }
}

mod jj {
    #[test]
    fn a() {
        super::first("jj", 0);
    }
    #[test]
    fn b() {
        super::second("jj", 0);
        super::own("jj", 0, &["collection", "held", "fence", "left_out", "lease", "ticks", "collecting", "queued"]);
    }
}

fn spans(config: &str, off: u64, family: &str, count: u64, run: impl Fn(u64, Sets) -> Vec<TraceRecord> + Sync + Send) {
    let with = sets(off);
    let lines = sweep(count, |seed| {
        drop((forced::take(), forced::sums()));
        let records = run(seed, with);
        let mut out = vec![format!("PROOF {config} {family} {seed} {}", digest(&records))];
        for (label, (count, sum, most)) in forced::sums() {
            out.push(format!("KEPT {config} {family} {seed} {label} {count} {sum} {most}"));
        }
        for span in forced::take() {
            let mut names: Vec<(String, u64)> = Vec::new();
            for record in &records {
                let at = record.at.as_nanos();
                if span.goes || at < span.from || at > span.to || record.node.is_none_or(|n| u64::from(n.get()) != span.server) { continue; }
                let text = format!("{:?}", record.event);
                let name: String = text.chars().take_while(char::is_ascii_alphanumeric).collect();
                if name.starts_with("Message") { continue; }
                match names.last_mut() { Some((last, n)) if *last == name => *n += 1, _ => names.push((name, 1)) }
            }
            let names: Vec<String> = names.iter().take(24).map(|(n, c)| if *c == 1 { n.clone() } else { format!("{n}*{c}") }).collect();
            out.push(format!("{} {config} {family} {seed} {} {} {} {} {} {} {} {}", if span.goes { "GOES" } else { "SPAN" }, span.server, span.label,
                span.range, span.from, span.to, span.tick, span.behind, if span.goes { format!("chain={}", span.chain) } else if names.is_empty() { "-".to_owned() } else { names.join(",") }));
        }
        out.join("\n")
    });
    println!("{}", lines.join("\n"));
}

mod late {
    use super::*;
    #[test]
    fn membership() {
        spans("spans", 0, "membership", 1000, |seed, (v, n, r)| membership::run_on_node(Cluster::Node, seed, v, n, r).records);
    }
    #[test]
    fn others() {
        spans("spans", 0, "node", 1000, |seed, (v, n, r)| raft::run_on_the_node(seed, v, n, r).records);
        spans("spans", 0, "shard", 1000, |seed, (v, n, r)| shard::run_of(seed, v, n, r).records().to_vec());
    }
}
