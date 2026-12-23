//! Not committed: the trace of every scenario that runs a node, hashed per seed, so that one
//! file run on two trees shows which runs differ. With the collector switched off, the merged
//! tree's runs are to be the joined tree's.

use ananke_env::sim::TraceRecord;
use ananke_raft::core::Variants;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;
use ananke_sim::raft::Cluster;
use ananke_sim::ranges::placeholder::{self, Arm};
use ananke_sim::{install, membership, r#move, quorum, raft, ranges, reseed, seeds, shard, split, sweep};

fn fnv(bytes: &[u8], mut hash: u64) -> u64 {
    for &byte in bytes {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    hash
}

/// The record count, a hash of the whole trace, and how many frames a collector sent.
fn line(name: &str, seed: u64, records: &[TraceRecord]) -> String {
    let mut hash = 0xcbf2_9ce4_8422_2325;
    for record in records {
        hash = fnv(format!("{record:?}").as_bytes(), hash);
    }
    // The collector's own frame: a run that holds none asked for nothing.
    let asked = records
        .iter()
        .filter(|record| {
            matches!(&record.event, ananke_env::TraceEvent::MessageSent { payload, .. }
                if payload.first() == Some(&0x52))
        })
        .count();
    format!("{name} {seed} {} {hash:016x} asks {asked}", records.len())
}

fn show(lines: Vec<Vec<String>>) {
    for l in lines.into_iter().flatten() {
        println!("IDENTITY {l}");
    }
}

#[test]
fn zz_identity_sweeps() {
    let (cores, node, range) = (
        Variants::default(),
        NodeVariants::correct(),
        RangeVariants::correct(),
    );
    show(sweep(seeds(), |seed| {
        vec![
            line("raft", seed, &raft::run(seed, cores).records),
            line("node", seed, &raft::run_on_the_node(seed, cores, node, range).records),
            line("membership-one-group", seed, &membership::run(seed, cores).records),
            line(
                "membership-node",
                seed,
                &membership::run_on_node(Cluster::Node, seed, cores, node, range).records,
            ),
            line("ranges", seed, ranges::run(seed, cores, node).records()),
            line("install", seed, &install::run(seed, cores, node).records),
            line("reseed", seed, &reseed::run(seed, cores, node).records),
        ]
    }));
}

#[test]
fn zz_identity_shard() {
    show(sweep(seeds(), |seed| vec![line("shard", seed, shard::run(seed).records())]));
}

#[test]
fn zz_identity_directed() {
    let (cores, node, range) = (
        Variants::default(),
        NodeVariants::correct(),
        RangeVariants::correct(),
    );
    show(sweep(seeds(), |seed| {
        let mut out = vec![
            line(
                "reseed-again",
                seed,
                &reseed::run_restarted_again(seed, cores, node).records,
            ),
            line("reseed-after-split", seed, &reseed::run_after_split(seed).records),
            line(
                "split-after-reseed",
                seed,
                &reseed::run_split_after_reseed(seed, node).records,
            ),
            line(
                "split-of-replayed",
                seed,
                &reseed::run_split_of_a_replayed_range(seed, node).records,
            ),
            line(
                "unconfirmable-stalled",
                seed,
                &reseed::run_unconfirmable_reads_stalled(seed).records,
            ),
            line(
                "unconfirmable",
                seed,
                &reseed::run_unconfirmable_reads(seed, cores).records,
            ),
            line("joiner-reseed", seed, &install::run_joiner_reseed(seed).records),
            line("quorum-node", seed, &quorum::node_run(seed, cores, node).records),
            line("split", seed, &split::run(seed, range).records),
            line("split-overlap", seed, &split::run_overlap(seed, range).records),
            line(
                "split-overlap-resplit",
                seed,
                &split::run_overlap_resplit(seed, node).records,
            ),
            line(
                "split-cut-from-start",
                seed,
                &split::run_cut_from_the_start(seed).records,
            ),
            line("late-copy", seed, &split::run_late_copy(seed, range).records),
            line("move", seed, &r#move::crash_stayer(seed, range).records),
            line(
                "shard-shaped",
                seed,
                shard::run_with(seed, shard::Schedule::shaped(seed), cores, node, range).records(),
            ),
            line(
                "shard-plain",
                seed,
                shard::run_with(seed, shard::Schedule::plain(seed), cores, node, range).records(),
            ),
        ];
        for (name, run) in [
            ("placeholder-cut", placeholder::cut(seed, Arm::Correct).map(|run| run.records)),
            (
                "placeholder-lost-voter",
                placeholder::lost_voter(seed, node).map(|run| run.records),
            ),
            (
                "placeholder-three-streams",
                placeholder::three_streams(seed, node).map(|run| run.records),
            ),
        ] {
            out.push(match run {
                Ok(records) => line(name, seed, &records),
                Err(_) => format!("{name} {seed} not built"),
            });
        }
        for (name, case) in [
            ("unheld-hint", split::ClientCase::HintOnNoReplica),
            ("unheld-after-split", split::ClientCase::AfterSplit),
            ("unheld-lookup", split::ClientCase::LookupPastNoReplica),
            ("unheld-every-server", split::ClientCase::EveryServerRefuses),
            ("unheld-copy", split::ClientCase::CopyToLeader),
            ("unheld-late", split::ClientCase::LateDuplicate),
            (
                "unheld-late-follower",
                split::ClientCase::LateDuplicateAtFollower { first: split::NODES },
            ),
        ] {
            for (net, label) in [(split::ClientNet::Lossless, "lossless")] {
                let run = split::run_unheld_client(seed, (range, node), case, net);
                out.push(line(&format!("{name}-{label}"), seed, &run.records));
            }
        }
        out
    }));
}
