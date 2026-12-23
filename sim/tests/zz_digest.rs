//! Temporary, never committed: a digest of every seed's whole trace, one line a seed.
//!
//! `DIGEST family seed hash records held released removed`: a hash of the text of every record but
//! the two that this branch adds (`RangeCollectionHeld`, `RangeCollectionReleased`), how many
//! records that is, how often a run holds each of the two, and how many replicas were collected.
//! The same file runs on the base, which has neither of the two.
use std::collections::hash_map::DefaultHasher;
use std::fmt::Write as _;
use std::hash::Hasher as _;

use ananke_env::sim::TraceRecord;
use ananke_raft::core::Variants;
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_shard::variant::NodeVariants;
use ananke_sim::collection::{self, Back, Shape};
use ananke_sim::raft::Cluster;
use ananke_sim::ranges::held::{self, Case};
use ananke_sim::ranges::left;
use ananke_sim::ranges::placeholder::{self, Arm};
use ananke_sim::split::{ClientCase, ClientNet};
use ananke_sim::{install, membership, r#move, quorum, raft, ranges, reseed, shard, split, sweep};

fn set() -> RangeVariants {
    RangeVariants::correct()
}

fn line(family: &str, seed: u64, records: &[TraceRecord]) -> String {
    let mut whole = DefaultHasher::new();
    let mut text = String::new();
    let (mut kept, mut held, mut released, mut removed) = (0u64, 0u64, 0u64, 0u64);
    for record in records {
        text.clear();
        write!(text, "{record:?}").expect("a string takes it");
        if text.contains("event: RangeCollectionHeld {") {
            held += 1;
            continue;
        }
        if text.contains("event: RangeCollectionReleased {") {
            released += 1;
            continue;
        }
        removed += u64::from(text.contains("event: RangeRemoved {"));
        kept += 1;
        whole.write(text.as_bytes());
    }
    format!(
        "DIGEST {family} {seed} {:016x} {kept} {held} {released} {removed}",
        whole.finish()
    )
}

fn print(family: &str, count: u64, run: impl Fn(u64) -> Vec<TraceRecord> + Sync + Send) {
    let lines = sweep(count, |seed| line(family, seed, &run(seed)));
    println!("{}", lines.join("\n"));
}

/// A run that the scenario says it did not build is a line of its own.
fn print_built(
    family: &str,
    count: u64,
    run: impl Fn(u64) -> Result<Vec<TraceRecord>, String> + Sync + Send,
) {
    let lines = sweep(count, |seed| match run(seed) {
        Ok(records) => line(family, seed, &records),
        Err(why) => {
            let mut said = DefaultHasher::new();
            said.write(why.as_bytes());
            format!("DIGEST {family} {seed} {:016x} 0 0 0 0", said.finish())
        }
    });
    println!("{}", lines.join("\n"));
}

#[test]
fn zz_digest_shard() {
    print("shard", 1000, |seed| shard::run(seed).records().to_vec());
}

#[test]
fn zz_digest_node() {
    print("node", 1000, |seed| {
        raft::run_on_the_node(seed, Variants::default(), NodeVariants::correct(), set()).records
    });
}

#[test]
fn zz_digest_membership() {
    print("membership-node", 1000, |seed| {
        membership::run_on(Cluster::Node, seed, Variants::default()).records
    });
}

#[test]
fn zz_digest_one_group() {
    print("one-group", 1000, |seed| {
        raft::run(seed, Variants::default()).records
    });
    print("one-group-membership", 1000, |seed| {
        membership::run(seed, Variants::default()).records
    });
}

#[test]
fn zz_digest_others() {
    let node = NodeVariants::correct;
    print("ranges", 1000, |seed| {
        ranges::run(seed, Variants::default(), node())
            .records()
            .to_vec()
    });
    print("split", 1000, |seed| split::run(seed, set()).records);
    print("reseed", 1000, |seed| {
        reseed::run(seed, Variants::default(), node()).records
    });
    print("install", 1000, |seed| {
        install::run(seed, Variants::default(), node()).records
    });
    print("quorum", 300, |seed| {
        quorum::node_run(seed, Variants::default(), node()).records
    });
    print("move", 1000, |seed| {
        r#move::crash_stayer(seed, set()).records
    });
}

#[test]
fn zz_digest_directed() {
    let node = NodeVariants::correct;
    let count = 200;
    print("split-overlap", count, |seed| {
        split::run_overlap(seed, set()).records
    });
    print("split-overlap-resplit", count, |seed| {
        split::run_overlap_resplit(seed, node()).records
    });
    print("split-cut-from-the-start", count, |seed| {
        split::run_cut_from_the_start(seed).records
    });
    print("split-late-copy", count, |seed| {
        split::run_late_copy(seed, set()).records
    });
    print("reseed-again", count, |seed| {
        reseed::run_restarted_again(seed, Variants::default(), node()).records
    });
    print("reseed-after-split", count, |seed| {
        reseed::run_after_split(seed).records
    });
    print("split-after-reseed", count, |seed| {
        reseed::run_split_after_reseed(seed, node()).records
    });
    print("split-of-replayed", count, |seed| {
        reseed::run_split_of_a_replayed_range(seed, node()).records
    });
    print("unconfirmable-stalled", count, |seed| {
        reseed::run_unconfirmable_reads_stalled(seed).records
    });
    print("unconfirmable", count, |seed| {
        reseed::run_unconfirmable_reads(seed, Variants::default()).records
    });
    print("joiner-reseed", count, |seed| {
        install::run_joiner_reseed(seed).records
    });
    for (name, plain) in [("shard-plain", true), ("shard-shaped", false)] {
        print(name, count, |seed| {
            let schedule = if plain {
                shard::Schedule::plain(seed)
            } else {
                shard::Schedule::shaped(seed)
            };
            shard::run_with(seed, schedule, Variants::default(), node(), set())
                .records()
                .to_vec()
        });
    }
    for (name, case) in [
        ("unheld-hint", ClientCase::HintOnNoReplica),
        ("unheld-after-split", ClientCase::AfterSplit),
        ("unheld-lookup", ClientCase::LookupPastNoReplica),
        ("unheld-every-server", ClientCase::EveryServerRefuses),
        ("unheld-copy", ClientCase::CopyToLeader),
        ("unheld-late", ClientCase::LateDuplicate),
        (
            "unheld-late-follower",
            ClientCase::LateDuplicateAtFollower {
                first: split::NODES,
            },
        ),
    ] {
        print(name, count, |seed| {
            split::run_unheld_client(seed, (set(), node()), case, ClientNet::Lossless).records
        });
    }
    print_built("placeholder-cut", count, |seed| {
        placeholder::cut(seed, Arm::Correct).map(|run| run.records)
    });
    print_built("placeholder-lost-voter", count, |seed| {
        placeholder::lost_voter(seed, node()).map(|run| run.records)
    });
    print_built("placeholder-three-streams", count, |seed| {
        placeholder::three_streams(seed, node()).map(|run| run.records)
    });
    for (name, case) in [
        ("held-non-voter", Case::NonVoter),
        ("held-part", Case::Part),
        ("held-non-voter-part", Case::NonVoterPart),
    ] {
        print_built(name, count, |seed| {
            held::beside(seed, case, set()).map(|run| run.records)
        });
    }
}

/// Every shape, on the correct node and with the leader that answers a node it names: the shapes
/// whose place in the list leaves `part` when divided by four.
fn shapes(part: usize) {
    for (at, shape) in Shape::ALL.into_iter().enumerate() {
        if at % 4 == part {
            print(shape.name(), 1000, |seed| {
                collection::run(seed, shape, set()).records
            });
            print(&format!("{}-named", shape.name()), 100, |seed| {
                let named = set().with(RangeVariant::CollectionAnswersNamedAsker);
                collection::run(seed, shape, named).records
            });
        }
    }
}

#[test]
fn zz_digest_shapes_0() {
    shapes(0);
}

#[test]
fn zz_digest_shapes_1() {
    shapes(1);
}

#[test]
fn zz_digest_shapes_2() {
    shapes(2);
}

#[test]
fn zz_digest_shapes_3() {
    shapes(3);
}

/// The runs that the merge of the return branch brought, and those of the same scenarios beside them.
#[test]
fn zz_digest_merged() {
    let below = || set().with(RangeVariant::ReturnsBelowRemoval);
    let over = || set().with(RangeVariant::SplitIgnoresHeldRightHalf);
    let twice = Shape::Back(Back::Twice);
    print("back-twice", 1000, |seed| {
        collection::run(seed, twice, set()).records
    });
    print("back-twice-below", 100, |seed| {
        collection::run(seed, twice, below()).records
    });
    print_built("left-split-after", 1000, |seed| {
        left::split_after(seed, set()).map(|run| run.records)
    });
    print_built("left-split-after-below", 100, |seed| {
        left::split_after(seed, below()).map(|run| run.records)
    });
    for (name, case) in [
        ("held-voter", Case::Voter),
        ("held-restarted", Case::Restarted),
        ("held-twice", Case::Twice),
    ] {
        print_built(name, 1000, |seed| {
            held::beside(seed, case, set()).map(|run| run.records)
        });
        print_built(&format!("{name}-over"), 100, |seed| {
            held::beside(seed, case, over()).map(|run| run.records)
        });
    }
    print("membership-node", 1000, |seed| {
        membership::run_on(Cluster::Node, seed, Variants::default()).records
    });
}
