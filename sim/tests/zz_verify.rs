//! Temporary, never committed: every run's whole trace as one number, for the two trees.
//!
//! `TRACE family seed fnv records end`: FNV-1a over 128 bits of what every record says (both of
//! its times, its node and its event), without the two events that one of the trees has not.
use std::fmt::{self, Write as _};

use ananke_env::sim::TraceRecord;
use ananke_raft::core::Variants;
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_shard::variant::{NodeVariant, NodeVariants};
use ananke_sim::collection::{self, Shape};
use ananke_sim::quorum::{self, Half};
use ananke_sim::raft::Cluster;
use ananke_sim::ranges::held::{self, Case};
use ananke_sim::ranges::placeholder::{self, Arm};
use ananke_sim::split::{ClientCase, ClientNet};
use ananke_sim::{install, membership, r#move, raft, ranges, reseed, shard, split, sweep};

struct Fnv(u128);

impl fmt::Write for Fnv {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        for byte in text.bytes() {
            self.0 = (self.0 ^ u128::from(byte)).wrapping_mul(0x0100_0000_0000_0000_0000_013B);
        }
        Ok(())
    }
}

fn line(family: &str, seed: u64, records: &[TraceRecord]) -> String {
    let mut whole = Fnv(0x6c62_272e_07bb_0142_62b8_2175_6295_c58d);
    let mut event = String::new();
    let mut kept = 0u64;
    let mut end = 0u64;
    for record in records {
        event.clear();
        write!(event, "{:?}", record.event).expect("a string takes it");
        if event.starts_with("RangeCollectionHeld") || event.starts_with("RangeCollectionReleased")
        {
            continue;
        }
        kept += 1;
        end = record.at.as_nanos();
        write!(
            whole,
            "{}|{}|{:?}|{event}\n",
            record.at.as_nanos(),
            record.decided.as_nanos(),
            record.node
        )
        .expect("a hash takes it");
    }
    format!("TRACE {family} {seed} {:032x} {kept} {end}", whole.0)
}

fn print(family: &str, count: u64, run: impl Fn(u64) -> Vec<TraceRecord> + Sync + Send) {
    let lines = sweep(count, |seed| line(family, seed, &run(seed)));
    println!("{}", lines.join("\n"));
}

/// A run that the scenario says it did not build has a line of its own, with why.
fn print_built(
    family: &str,
    count: u64,
    run: impl Fn(u64) -> Result<Vec<TraceRecord>, String> + Sync + Send,
) {
    let lines = sweep(count, |seed| match run(seed) {
        Ok(records) => line(family, seed, &records),
        Err(why) => {
            let mut said = Fnv(0x6c62_272e_07bb_0142_62b8_2175_6295_c58d);
            said.write_str(&why).expect("a hash takes it");
            format!("TRACE {family} {seed} {:032x} 0 0", said.0)
        }
    });
    println!("{}", lines.join("\n"));
}

fn set() -> RangeVariants {
    RangeVariants::correct()
}

fn node() -> NodeVariants {
    NodeVariants::correct()
}

#[test]
fn zz_sweeps() {
    print("shard", 1000, |seed| shard::run(seed).records().to_vec());
    print("node", 1000, |seed| {
        raft::run_on_the_node(seed, Variants::default(), node(), set()).records
    });
    print("membership-node", 1000, |seed| {
        membership::run_on(Cluster::Node, seed, Variants::default()).records
    });
    print("one-group", 1000, |seed| {
        raft::run(seed, Variants::default()).records
    });
    print("one-group-membership", 1000, |seed| {
        membership::run(seed, Variants::default()).records
    });
    print("move", 1000, |seed| {
        r#move::crash_stayer(seed, set()).records
    });
}

#[test]
fn zz_others() {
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
    print("quorum-node", 300, |seed| {
        quorum::node_run(seed, Variants::default(), node()).records
    });
    for (name, half) in [("quorum-blocked", Half::Blocked), ("quorum-open", Half::Open)] {
        print(name, 200, |seed| {
            quorum::run(seed, Variants::default(), half).records
        });
    }
}

#[test]
fn zz_directed() {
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
    print("shard-plain", count, |seed| {
        shard::run_with(seed, shard::Schedule::plain(seed), Variants::default(), node(), set())
            .records()
            .to_vec()
    });
    print("shard-shaped", count, |seed| {
        shard::run_with(seed, shard::Schedule::shaped(seed), Variants::default(), node(), set())
            .records()
            .to_vec()
    });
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
        ("held-voter", Case::Voter),
        ("held-restarted", Case::Restarted),
        ("held-non-voter", Case::NonVoter),
        ("held-part", Case::Part),
        ("held-non-voter-part", Case::NonVoterPart),
    ] {
        print_built(name, count, |seed| {
            held::beside(seed, case, set()).map(|run| run.records)
        });
        print_built(&format!("{name}-over"), 50, |seed| {
            let over = set().with(RangeVariant::SplitIgnoresHeldRightHalf);
            held::beside(seed, case, over).map(|run| run.records)
        });
    }
    // Broken nodes too: what a pin or a variant's test replays must not move either.
    print("sweeps-unhosted", 100, |seed| {
        let admits = NodeVariants::correct().with(NodeVariant::AdmitsAnUnhostedRange);
        raft::run_on_the_node(seed, Variants::default(), admits, set()).records
    });
}

#[test]
fn zz_shapes() {
    for shape in Shape::ALL {
        print(shape.name(), 1000, |seed| {
            collection::run(seed, shape, set()).records
        });
        for (name, variant) in [
            ("named", RangeVariant::CollectionAnswersNamedAsker),
            ("lease", RangeVariant::LeaseAnswersACollector),
            ("below", RangeVariant::ReturnsBelowRemoval),
            ("streams-term", RangeVariant::ReturnsInTheStreamsTerm),
        ] {
            print(&format!("{}-{name}", shape.name()), 50, |seed| {
                collection::run(seed, shape, set().with(variant)).records
            });
        }
    }
}
