//! The parallel driver changes nothing about a seed (D-040): a seed run alone and
//! the same seed run inside the driver, beside its neighbours on other threads,
//! produce the same trace, byte for byte, for every scenario. Every pinned hash and
//! every failing seed therefore means the same thing whichever way the sweep ran.
//!
//! The same runs show that a panic after a scenario's report leaves the scenario's own
//! trace, with its messages decoded (D-198).

use std::panic::{AssertUnwindSafe, resume_unwind};
use std::time::Duration;

use ananke_env::TraceEvent;
use ananke_env::sim::{TraceRecord, catch_sim_panic};
use ananke_raft::core::{Variant as RaftVariant, Variants};
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;
use ananke_sim::balance::{self, cluster, five, grown, thousand};
use ananke_sim::copies;
use ananke_sim::cores::schedules;
use ananke_sim::far_behind::{self, Order};
use ananke_sim::lean::{Caps, lean};
use ananke_sim::r#move::collecting::{Leaves, crash_collecting};
use ananke_sim::r#move::{replaying, retried, silent, superseded};
use ananke_sim::raft::Cluster;
use ananke_sim::ranges::addresses::{self, Outage, TheTwo};
use ananke_sim::ranges::held::{self, Case};
use ananke_sim::ranges::left::{self, Back};
use ananke_sim::ranges::placeholder::{self, Arm, Third};
use ananke_sim::ranges::slots::{self, Fate};
use ananke_sim::ranges::waits::{self, End};
use ananke_sim::ranges::{lags, queued, ways};
use ananke_sim::returning::{self, Claim, Ending, Rules};
use ananke_sim::scale::{self, Shape};
use ananke_sim::split::placeholder::{
    Between, SLOW_DISKS, SLOWEST_DISK, run_long, run_lost_and_behind, run_slow_disk,
    run_slow_disk_whole, run_two_candidates,
};
use ananke_sim::split::twice::{self, Refuser};
use ananke_sim::{
    collection, echo, engine, install, lease, left_out, membership, merge, r#move, quorum, raft,
    ranges, reseed, reseed_cut_short, shard, split, sweep, takes, wal,
};
use ananke_storage::Variant as WalVariant;
use moirae_trace::trace_hash;

/// Every seed of a batch, both ways, for the cheapest scenario; one seed among its
/// neighbours for each of the others, the raft sweep being the heaviest.
#[test]
fn a_seed_inside_the_driver_gives_the_sequential_trace() {
    let alone: Vec<String> = (0..8)
        .map(|seed| trace_hash(&echo::run(seed, echo::Variant::NoSyncDir).jsonl))
        .collect();
    let together = sweep(8, |seed| {
        trace_hash(&echo::run(seed, echo::Variant::NoSyncDir).jsonl)
    });
    assert_eq!(alone, together, "echo");

    same_inside_the_driver("wal", |seed| wal::run(seed, WalVariant::Correct).jsonl);
    same_inside_the_driver("engine", |seed| {
        engine::run(seed, engine::Variant::Correct).jsonl
    });
    // PROPOSED(D-054): the live install's crash test is the engine scenario with
    // installs and crashes aimed at them.
    same_inside_the_driver("engine with installs", |seed| {
        engine::run_with(seed, engine::Schedule::install(), engine::Variant::Correct).jsonl
    });
    same_inside_the_driver("raft", |seed| raft::run(seed, RaftVariant::Correct).jsonl());
    // It starts its simulator in a place of its own, and so names its decoder there (D-198).
    same_inside_the_driver("one group's quorum", |seed| {
        quorum::run(seed, RaftVariant::Correct, quorum::Half::Open).jsonl()
    });
    // D-213: a change whose leader is gone.
    same_inside_the_driver("one group's unfinished change", |seed| {
        left_out::unfinished(Cluster::OneGroup, seed, RaftVariant::Correct).jsonl()
    });
    same_inside_the_driver("one group's restart of a server that is out", |seed| {
        let removal = left_out::Removal::Applied;
        left_out::started_again(Cluster::OneGroup, seed, RaftVariant::Correct, removal).jsonl()
    });
    // D-219: a leader that an answer deposes.
    same_inside_the_driver("one group's lead handed over", |seed| {
        left_out::handed_over(Cluster::OneGroup, seed, RaftVariant::Correct).jsonl()
    });
    the_shapes_of_a_lease_inside_the_driver(Cluster::OneGroup);
}

/// The shapes of `sim/lease.rs`, each a scenario of its own.
// D-215
fn the_shapes_of_a_lease_inside_the_driver(cluster: Cluster) {
    type Shape = fn(Cluster, u64, Variants) -> lease::Report;
    let shapes: [(&str, Shape); 7] = [
        ("a read at a leader that handed over", lease::hand_over),
        ("a read after a follower's restart", lease::restart),
        ("a hand-over that is lost", lease::lost_hand_over),
        ("a voter that stood still", |cluster, seed, cores| {
            lease::late_voter(cluster, seed, cores, lease::Late::StoodStill)
        }),
        ("a voter whose write is slow", |cluster, seed, cores| {
            lease::late_voter(cluster, seed, cores, lease::Late::SlowWrite)
        }),
        ("an answer to an earlier office", lease::earlier_office),
        (
            "a group whose first append comes late",
            |cluster, seed, cores| {
                lease::late_first_append(cluster, seed, cores).expect("the group commits")
            },
        ),
    ];
    for (name, shape) in shapes {
        same_inside_the_driver(&format!("{name}, {cluster:?}"), |seed| {
            shape(cluster, seed, Variants::default()).checked.jsonl()
        });
    }
}

/// A scenario's seed 42 run alone and the same seed inside the driver beside its
/// neighbours give one trace, for `trace`, the scenario's trace as text. A panic after the
/// report then leaves a trace that reads like it (D-198), in which every packet is shown as
/// what it is (D-166). The correct system sends nothing that a receiver cannot read, so a
/// packet that shows as malformed was given to the wrong decoder.
fn same_inside_the_driver(name: &str, trace: impl Fn(u64) -> String + Sync + Send) {
    let alone = trace(42);
    let together = sweep(4, |seed| match 40 + seed {
        42 => with_what_a_panic_leaves(|| trace(42)),
        seed => (trace(seed), String::new()),
    });
    let (own, left) = &together[2];
    assert!(*own == alone, "{name}");
    let reads = if WITHOUT_A_PEER.contains(&name) {
        left.contains(r#""type":"client.request""#)
    } else {
        reads_like(name, left, own)
    };
    assert!(
        reads,
        "{name}: a panic after the report leaves a trace that reads otherwise"
    );
    let unread = left.lines().find(|line| line.contains(r#"malformed""#));
    assert_eq!(unread, None, "{name}: its decoder does not know a packet");
}

/// `trace`'s text, and the trace that a panic leaves once it is read.
fn with_what_a_panic_leaves(trace: impl FnOnce() -> String) -> (String, String) {
    let mut own = String::new();
    let stopped = catch_sim_panic::<()>(AssertUnwindSafe(|| {
        own = trace();
        // `panic!` would print its message in the log of a test that passes.
        resume_unwind(Box::new("after the report"))
    }));
    let left = stopped
        .err()
        .and_then(|panic| panic.trace)
        .expect("the scenario ran a simulation");
    (own, left.jsonl().expect("the trace exports to moirae v2"))
}

/// The scenarios of one node whose peers never start. Its batches go to addresses that nobody
/// ever bound, and the export has no lane for such a message: it writes a line that shows no
/// packet (`ananke.net.unmapped`). So these runs show no `shard.batch`. The packets that they
/// show are those that the node sends to itself: the requests of its own client, the `meta`
/// task, and the answers to them. The type of a request says that the run named its decoder.
// D-198
const WITHOUT_A_PEER: [&str; 4] = [
    "one node alone",
    "a node refused whole",
    "a node refused whole, started again",
    "a node refused whole twice",
];

/// Whether `left`, the trace of a panic after the report, reads like `own`, the scenario's.
fn reads_like(name: &str, left: &str, own: &str) -> bool {
    if !own.starts_with('{') {
        // `own` is the records, with no message decoded. Decoded, they are the node's batches.
        return left.contains(r#""type":"shard.batch""#);
    }
    // Split's scenarios take their header before their last address is bound, so their own
    // export has no node for the messages from it. The panic's has one, and must show more of
    // them than their length. Nothing else may differ.
    let early = name.starts_with("split's");
    let named_only_here = |left: &str, own: &str| {
        own.contains("ananke.net.unmapped") && !left.contains(r#""type":"bytes""#)
    };
    left.lines().count() == own.lines().count()
        && left
            .lines()
            .zip(own.lines())
            .enumerate()
            .all(|(line, (left, own))| {
                left == own || early && (line == 0 || named_only_here(left, own))
            })
}

/// The scenarios that run the node of SHARD.md §4, each on one seed among its neighbours:
/// every Phase 3 scenario's pinned seed means the same whichever way its sweep ran.
/// `sim/reseed.rs`, `sim/install.rs`, `sim/move.rs`, `sim/ranges/placeholder.rs`,
/// `sim/ranges/held.rs` and `sim/ranges/left.rs` keep no moirae header in their reports, so
/// theirs is the records themselves, which is the moirae export's whole input but for the header.
///
/// A scenario's directed runs join it beside its sweep, each on the correct system. Each
/// builds a shape of its own and its tests sweep it or pin seeds of it, so it is a scenario
/// of its own here (SHARD.md §11, env 7). The sharded sweep joins on each of the five
/// schedules `shard::Schedule` builds, since its pins run all of them: the one its sweep draws
/// (`shard::run`); `shard::Schedule::moving_plainly` and `shard::Schedule::without_moves`, the
/// sweep's before the harder moves and before any move; `shard::Schedule::shaped`, the sweep's
/// before `Fault::MetaReorder`, which the pins found there run (`shaped_of` in
/// `sim/tests/shard.rs`); and `shard::Schedule::plain`, which the pins found on the schedule
/// with no shape run (`pinned` and `pinned_of` there).
// D-113: the node scenarios join the driver's proof.
// SHARD.md §11, env 7: the directed runs Stage C added join it (#162's S13).
#[test]
fn a_seed_of_a_node_scenario_inside_the_driver_gives_the_sequential_trace() {
    let (cores, node, range) = (
        Variants::default(),
        NodeVariants::correct(),
        RangeVariants::correct(),
    );
    same_inside_the_driver("the node under the raft sweep's arms", |seed| {
        raft::run_on_the_node(seed, cores, node, range).jsonl()
    });
    same_inside_the_driver("the node scenario", |seed| {
        ranges::run(seed, cores, node).checked.jsonl()
    });
    // D-180
    same_inside_the_driver("a placeholder cut off from range 0", |seed| {
        let run = placeholder::cut(seed, Arm::Correct).expect("the cut is built");
        format!("{:?}", run.records)
    });
    same_inside_the_driver("a voter lost while range 0 has no leader", |seed| {
        let run = placeholder::lost_voter(seed, node, range).expect("the voter is lost");
        format!("{:?}", run.records)
    });
    same_inside_the_driver("three streams at two receive slots", |seed| {
        let run = placeholder::three_streams(seed, node, range, Third::NamesAnother)
            .expect("the streams are opened");
        format!("{:?}", run.records)
    });
    // D-214
    for case in [Case::Voter, Case::NonVoter, Case::Part] {
        same_inside_the_driver("a split beside its right half", |seed| {
            let run = held::beside(seed, case, range).expect("the split is built");
            format!("{:?}", run.records)
        });
    }
    // D-211
    for back in [Back::Snapshot, Back::Log] {
        same_inside_the_driver("a split after its right half was left", |seed| {
            let run = left::split_after(seed, range, back).expect("the split is built");
            format!("{:?}", run.records)
        });
    }
    same_inside_the_driver("membership on the node", |seed| {
        membership::run_on_node(Cluster::Node, seed, cores, node, range).jsonl()
    });
    // D-273
    same_inside_the_driver("many ranges that stand still", |seed| {
        scale::run(seed, Shape::of(10)).checked.jsonl()
    });
    same_inside_the_driver("quorum on the node", |seed| {
        quorum::node_run(seed, cores, node).jsonl()
    });
    // D-213: a change whose leader is gone.
    same_inside_the_driver("the unfinished change on the node", |seed| {
        left_out::unfinished(Cluster::Node, seed, cores).jsonl()
    });
    same_inside_the_driver("the restart of a server that is out on the node", |seed| {
        let removal = left_out::Removal::Applied;
        left_out::started_again(Cluster::Node, seed, cores, removal).jsonl()
    });
    // D-219: a leader that an answer deposes.
    same_inside_the_driver("the lead handed over on the node", |seed| {
        left_out::handed_over(Cluster::Node, seed, cores).jsonl()
    });
    same_inside_the_driver("the install scenario", |seed| {
        format!("{:?}", install::run(seed, cores, node).records)
    });
    same_inside_the_driver("the install scenario's joiner re-seeded", |seed| {
        format!("{:?}", install::run_joiner_reseed(seed).records)
    });
    same_inside_the_driver("the re-seed scenario", |seed| {
        format!("{:?}", reseed::run(seed, cores, node).records)
    });
    same_inside_the_driver("the re-seed scenario restarted again", |seed| {
        format!(
            "{:?}",
            reseed::run_restarted_again(seed, cores, node).records
        )
    });
    same_inside_the_driver("the re-seed after a split", |seed| {
        format!("{:?}", reseed::run_after_split(seed).records)
    });
    same_inside_the_driver("the split after a re-seed", |seed| {
        format!("{:?}", reseed::run_split_after_reseed(seed, node).records)
    });
    same_inside_the_driver("the split of a replayed range", |seed| {
        format!(
            "{:?}",
            reseed::run_split_of_a_replayed_range(seed, node).records
        )
    });
    same_inside_the_driver("the unconfirmable reads, stalled", |seed| {
        format!(
            "{:?}",
            reseed::run_unconfirmable_reads_stalled(seed).records
        )
    });
    same_inside_the_driver("the unconfirmable reads", |seed| {
        format!("{:?}", reseed::run_unconfirmable_reads(seed, cores).records)
    });
    same_inside_the_driver("split's vote shape", |seed| split::run(seed, range).jsonl());
    same_inside_the_driver("split's overlap shape", |seed| {
        split::run_overlap(seed, range).jsonl()
    });
    same_inside_the_driver("split's overlap shape with R split again", |seed| {
        split::run_overlap_resplit(seed, node).jsonl()
    });
    same_inside_the_driver("split's follower cut from the start", |seed| {
        split::run_cut_from_the_start(seed).jsonl()
    });
    // PROPOSED(D-147): Q10's late copy as far as a split reaches it.
    same_inside_the_driver("split's late copy", |seed| {
        split::run_late_copy(seed, range).jsonl()
    });
    // D-166: the collector's directed runs, one shape for each case. They share one fixture.
    for shape in collection::Shape::ALL {
        same_inside_the_driver(shape.name(), |seed| {
            collection::run(seed, shape, range).jsonl()
        });
    }
    // D-195: the directed client runs, one shape for each case.
    for (name, case) in [
        (
            "split's client whose hint names a node with no replica",
            split::ClientCase::HintOnNoReplica,
        ),
        (
            "split's client with a cache from before the split",
            split::ClientCase::AfterSplit,
        ),
        (
            "split's client whose lookups reach a node with no replica",
            split::ClientCase::LookupPastNoReplica,
        ),
        (
            "split's client that every server refuses",
            split::ClientCase::EveryServerRefuses,
        ),
        (
            "split's copy of a write to the leader",
            split::ClientCase::CopyToLeader,
        ),
        (
            "split's late copy after a `NotLeader`",
            split::ClientCase::LateDuplicate,
        ),
        (
            "split's late copy at a follower",
            split::ClientCase::LateDuplicateAtFollower {
                first: split::NODES,
            },
        ),
    ] {
        same_inside_the_driver(name, |seed| {
            split::run_unheld_client(seed, (range, node), case, split::ClientNet::Lossless).jsonl()
        });
    }
    // D-215
    the_shapes_of_a_lease_inside_the_driver(Cluster::Node);
    // D-168: a move with a stayer down.
    same_inside_the_driver("the move's hold", |seed| {
        format!("{:?}", r#move::crash_stayer(seed, range).records)
    });
    // D-229: a move whose outgoing node leads, and is cut off with an entry that is replaced.
    same_inside_the_driver("the move's leader cut off", |seed| {
        format!("{:?}", superseded::cut_off_leader(seed, range).records)
    });
    // D-167: a move whose outgoing node crashes at its collection, by both ways to its proof.
    for leaves in Leaves::ALL {
        same_inside_the_driver(
            &format!("the move's crash at a collection, {leaves:?}"),
            |seed| format!("{:?}", crash_collecting(seed, leaves, range).records),
        );
    }
    same_inside_the_driver("the sharded sweep", |seed| shard::run(seed).jsonl());
    same_inside_the_driver("the sharded sweep with plain moves alone", |seed| {
        let schedule = shard::Schedule::moving_plainly(seed);
        shard::run_with(seed, schedule, cores, node, range).jsonl()
    });
    same_inside_the_driver("the sharded sweep without a move", |seed| {
        shard::run_without_moves(seed, cores, node, range).jsonl()
    });
    same_inside_the_driver("the sharded sweep on the shaped schedule", |seed| {
        shard::run_with(seed, shard::Schedule::shaped(seed), cores, node, range).jsonl()
    });
    same_inside_the_driver("the sharded sweep on the plain schedule", |seed| {
        shard::run_with(seed, shard::Schedule::plain(seed), cores, node, range).jsonl()
    });
}

/// [`same_inside_the_driver`] for a run whose report keeps its records and no moirae header.
fn same_records_inside_the_driver(
    name: &str,
    records: impl Fn(u64) -> Vec<TraceRecord> + Sync + Send,
) {
    same_inside_the_driver(name, |seed| format!("{:?}", records(seed)));
}

/// The directed runs of a move and of a split that have a file of their own under `sim/move/`
/// and `sim/split/`, with `restart_receiver` of `sim/move.rs`. Each builds a shape of its own
/// that its tests sweep, on the correct system, so each is a scenario of its own.
// SHARD.md §11, env 7; §12, what every stage's exit asks.
#[test]
fn a_seed_of_a_directed_move_or_split_inside_the_driver_gives_the_sequential_trace() {
    let (cores, node, range) = (
        Variants::default(),
        NodeVariants::correct(),
        RangeVariants::correct(),
    );
    same_records_inside_the_driver("the move's receiver restarted", |seed| {
        r#move::restart_receiver(seed, range).records
    });
    same_records_inside_the_driver("the move begun again", |seed| {
        retried::crash_feeding(seed, range).records
    });
    same_records_inside_the_driver("the move's learner that replays a split", |seed| {
        replaying::replay_a_split(seed, range).records
    });
    same_records_inside_the_driver("the move's incoming node crashed", |seed| {
        silent::crash_incoming(seed, cores).records
    });
    for hidden in [false, true] {
        same_records_inside_the_driver(
            &format!("the move that completes late, its leader hidden: {hidden}"),
            |seed| silent::complete_late(seed, hidden).records,
        );
    }
    for held in [false, true] {
        same_records_inside_the_driver(
            &format!("the move that only meta tells of, its answers held: {held}"),
            |seed| silent::leave_only_meta(seed, held).records,
        );
    }
    same_records_inside_the_driver("the move to a slow server", |seed| {
        silent::feed_slowly(seed).records
    });
    same_records_inside_the_driver("the split's crash at its apply", |seed| {
        split::crash::crash_splitting(seed, range).records
    });
    same_records_inside_the_driver("the split's crash before its trace", |seed| {
        split::restated::crash_before_the_trace(seed).records
    });
    same_records_inside_the_driver("the split's placeholder, lost and behind", |seed| {
        run_lost_and_behind(seed, range).records
    });
    same_records_inside_the_driver("the split's placeholder over a long time", |seed| {
        run_long(seed, cores, node).records
    });
    // D-270: a stream that goes on over several offices of its sender.
    for (disk, lasts) in SLOW_DISKS {
        same_records_inside_the_driver(
            &format!("the split's right half with one copy, on a disk of {disk:?} an operation"),
            |seed| run_slow_disk(seed, range, node, (disk, lasts)).records,
        );
    }
    same_records_inside_the_driver(
        "the split's right half with two copies, one on such a disk",
        |seed| run_slow_disk_whole(seed, SLOWEST_DISK).records,
    );
    for between in [Between::Restart, Between::TheSplit] {
        same_records_inside_the_driver(
            &format!("the split's two candidates, {between:?}"),
            |seed| run_two_candidates(seed, range, between).records,
        );
    }
    for refuser in [Refuser::Proposer, Refuser::Follower, Refuser::LastTarget] {
        same_inside_the_driver(
            &format!("split's late copy of a write sent twice, {refuser:?}"),
            |seed| twice::run(seed, (range, node), refuser).jsonl(),
        );
    }
}

/// The directed runs of the node's ranges and of its re-seed, as the test above has those of a
/// move and of a split.
// SHARD.md §11, env 7; §12, what every stage's exit asks.
#[test]
fn a_seed_of_a_directed_run_of_the_node_inside_the_driver_gives_the_sequential_trace() {
    let (node, range) = (NodeVariants::correct(), RangeVariants::correct());
    let short = Duration::from_millis(600);
    same_records_inside_the_driver("one node alone", |seed| ranges::alone(seed, short));
    same_records_inside_the_driver("a node refused whole", |seed| {
        ranges::refused_whole(seed, short, node, range)
    });
    same_records_inside_the_driver("a node refused whole, started again", |seed| {
        ranges::refused_whole_restarted(seed, short, node, range).0
    });
    // D-225
    same_records_inside_the_driver("a node refused whole twice", |seed| {
        ranges::refused_whole_twice(seed, Duration::from_secs(2), node)
    });
    same_inside_the_driver("the node scenario with snapshots", |seed| {
        ranges::asking_for_snapshots(seed, 12).checked.jsonl()
    });
    same_records_inside_the_driver("three streams at one receive slot", |seed| {
        let run = placeholder::three_streams_at_one_slot(seed);
        run.expect("the streams are opened").records
    });
    for fate in [Fate::Leave, Fate::Stay] {
        same_records_inside_the_driver(&format!("a third stream's slot, {fate:?}"), |seed| {
            let run = slots::third(seed, node, fate);
            run.expect("the third stream is opened").records
        });
    }
    for outage in [
        Outage::NobodyMayLead,
        Outage::AllDown,
        Outage::RightHalfAlone,
    ] {
        same_records_inside_the_driver(&format!("joiners' addresses, {outage:?}"), |seed| {
            let run = addresses::restarted(seed, outage, range);
            run.expect("the restart is built").records
        });
    }
    same_records_inside_the_driver("joiners' addresses in the leader's file", |seed| {
        let run = addresses::restarted_where_the_leaders_file_names_them(seed, range);
        run.expect("the restart is built").records
    });
    for the_two in [TheTwo::RunOn, TheTwo::StartAgain] {
        same_records_inside_the_driver(
            &format!("joiners fed a live install, {the_two:?}"),
            |seed| {
                let run = addresses::fed_a_live_install(seed, the_two, range);
                run.expect("the install is built").records
            },
        );
    }
    same_records_inside_the_driver("a replica that lags", |seed| {
        lags::lagging(seed, range)
            .expect("the lag is built")
            .records
    });
    same_records_inside_the_driver("a queue at a receive slot", |seed| {
        queued::queued(seed, node)
            .expect("the queue is built")
            .records
    });
    for end in [End::Answered, End::LeadMoved] {
        same_records_inside_the_driver(&format!("a wait that ends, {end:?}"), |seed| {
            let run = waits::waited(seed, end, range);
            run.expect("the wait is built").records
        });
    }
    for case in [
        ways::Case::Values,
        ways::Case::Outside,
        ways::Case::Described,
        ways::Case::Worse,
        ways::Case::Later,
    ] {
        same_records_inside_the_driver(&format!("a way to a replica, {case:?}"), |seed| {
            ways::traced(seed, case, node).expect("the way is built").1
        });
    }
    // D-212
    same_records_inside_the_driver("the re-seed cut short", |seed| {
        reseed_cut_short::run(seed, reseed_cut_short::Crash::of(seed), node).records
    });
    same_records_inside_the_driver("the re-seed whose end is forgotten", |seed| {
        reseed::run_forgetting_the_end(seed).records
    });
    for order in [Order::LossFirst, Order::AwayFirst] {
        same_records_inside_the_driver(&format!("a server far behind, {order:?}"), |seed| {
            far_behind::run(seed, order).records
        });
    }
    // D-301
    same_records_inside_the_driver("a server that comes back to its copies", |seed| {
        copies::run(seed, copies::Setup::correct(), seed % 2 == 1).records
    });
}

/// The runs of the rebalancer, one shape for each case, and the one whose leaders go to nodes
/// that were registered later. Two seconds are enough here: by then a rebalancer has decided a
/// hand-over in each of them.
// SHARD.md §11, env 7; §12, what every stage's exit asks. D-257
#[test]
fn a_seed_of_the_rebalancer_inside_the_driver_gives_the_sequential_trace() {
    let afterwards = Duration::from_secs(2);
    let decided = |records: &[TraceRecord]| {
        let of_a_rebalancer =
            |record: &TraceRecord| matches!(record.event, TraceEvent::LeaderTransferDecided { .. });
        records.iter().any(of_a_rebalancer)
    };
    for shape in balance::Shape::ALL {
        same_records_inside_the_driver(&format!("the rebalancer, {shape:?}"), |seed| {
            let run = balance::run(seed, shape, RangeVariants::correct(), afterwards);
            assert!(
                decided(&run.records),
                "seed {seed}, {shape:?}: no hand-over"
            );
            run.records
        });
    }
    same_records_inside_the_driver("the rebalancer with five nodes", |seed| {
        let run = five::run(seed, afterwards);
        assert!(decided(&run.records), "seed {seed}: no hand-over");
        run.records
    });
}

/// The run in which ten ranges on ten nodes become a thousand, up to a million and a half records: ten ranges
/// are spread and split into a hundred, these are spread, and their own splits have begun. The rest of them is
/// more of the same, and what comes after them is the run below. The records are compared as they are, for as
/// text they would take gigabytes, and the messages in them are those of the other runs of the node.
// SHARD.md §11, env 7; §12, what every stage's exit asks. D-284
#[test]
fn a_seed_of_a_cluster_that_splits_its_ranges_inside_the_driver_gives_the_sequential_trace() {
    let caps = Caps {
        records: 1_500_000,
        ..thousand::CAPS
    };
    let begun = |seed| {
        let (range, node) = (RangeVariants::correct(), NodeVariants::correct());
        let quiet = Duration::ZERO;
        let run = lean(|| thousand::run_watched(seed, quiet, range, node, caps, |_, _| {}));
        let stopped = run.stopped.unwrap_or_default();
        assert!(stopped.contains("1500000"), "seed {seed}: {stopped}");
        let splits: Vec<usize> = run.parts.iter().map(|part| part.splits).collect();
        let into_the_second = matches!(splits[..], [10, 0, 90, 0, 100..900]);
        assert!(into_the_second, "seed {seed}: {splits:?}");
        run.records
    };
    let alone = begun(42);
    let together = sweep(4, |seed| match 40 + seed {
        42 => begun(42) == alone,
        seed => begun(seed) != alone,
    });
    assert_eq!(together, [true; 4], "a cluster that splits its ranges");
}

/// The run in which a cluster gets a node and loses one, with faults, in its form with few ranges: the code
/// of the whole one, and a quarter of its moves. Its trace is whole, since a lean one has no packet to read.
// SHARD.md §11, env 7; §12, what every stage's exit asks. D-283
#[test]
fn a_seed_of_a_cluster_that_gets_a_node_inside_the_driver_gives_the_sequential_trace() {
    same_records_inside_the_driver("a cluster that gets a node and loses one", |seed| {
        let correct = RangeVariants::correct();
        let run = cluster::run_of(cluster::FEW, seed, true, correct, Duration::from_secs(2));
        assert_eq!(run.stopped, None, "seed {seed}");
        assert!(
            run.faults
                .iter()
                .any(|fault| fault.kind == cluster::Kind::Crash)
        );
        run.records.to_vec()
    });
}

/// A run of a merge with its name.
type Merge<'a> = (&'a str, &'a (dyn Fn(u64) -> merge::Report + Sync));

/// The runs of a merge, one for each way in which `sim/merge/` starts its cluster, and more where runs
/// that start alike draw in another way; then one of `sim/balance/grown.rs` and that of `sim/takes.rs`.
/// Which run stands for which others is in D-285.
// SHARD.md §11, env 7; §12, what every stage's exit asks.
#[test]
fn a_seed_of_a_directed_merge_inside_the_driver_gives_the_sequential_trace() {
    let correct = RangeVariants::correct();
    let freeze = merge::crash::Entry::Freeze;
    let merges: [Merge; 10] = [
        ("a freeze and an unfreeze, twice", &|seed| {
            merge::frozen_and_freed_twice(seed, Duration::from_secs(1))
        }),
        ("a crash at a freeze", &|seed| {
            merge::crash::crash_at(seed, freeze).run
        }),
        ("a coordinator's merge", &|seed| {
            merge::coordinated::first_merge(seed).run
        }),
        ("a crash at the merge", &|seed| {
            merge::after::crash_at_the_merge(seed).run
        }),
        ("a merge of ranges that are apart", &|seed| {
            merge::apart::apart(seed, correct).run
        }),
        ("a replica that stands still", &|seed| {
            merge::stalled::stalled(seed, true).run
        }),
        ("an abort that is not heard", &|seed| {
            merge::unheard::unheard(seed, correct).run
        }),
        ("an office below the merge", &|seed| {
            merge::unapplied::unapplied(seed, correct, None).run
        }),
        ("a question as the attempt aborts", &|seed| {
            merge::told::asked_as_it_aborts(seed).run
        }),
        ("a late copy", &|seed| {
            merge::late::late_copy(seed, correct).run
        }),
    ];
    for (name, run) in merges {
        same_records_inside_the_driver(name, |seed| run(seed).records);
    }
    same_records_inside_the_driver("the rebalancer on a grown cluster", |seed| {
        let shape = grown::Shape::Leader;
        grown::run(seed, shape, correct, Duration::from_secs(1)).records
    });
    same_records_inside_the_driver("one take at a time", |seed| {
        takes::run(seed, correct).records
    });
}

/// Eight walks of a scenario that drives the cores with no simulator give inside the driver
/// what they give alone. Such a walk leaves no trace, so `walk` is what it says of itself as
/// text: every step of a schedule, or what the walk counted and where it ended.
fn same_walks_inside_the_driver(name: &str, walk: impl Fn(u64) -> String + Sync + Send) {
    let alone: Vec<String> = (0..8).map(&walk).collect();
    let together = sweep(8, &walk);
    assert!(alone == together, "{name}");
}

/// The scenarios that drive the cores with no simulator: `sim/cores/schedules.rs`,
/// `sim/returning.rs` and the worlds of `sim/left_out.rs`.
// SHARD.md §11, env 7; §12, what every stage's exit asks.
#[test]
fn a_walk_over_the_cores_inside_the_driver_is_the_sequential_walk() {
    for world in schedules::WORLDS {
        same_walks_inside_the_driver(world.name, |number| {
            schedules::replay(world, Variants::default(), number)
        });
    }
    same_walks_inside_the_driver("the worlds of servers that are out", |seed| {
        format!("{:?}", left_out::worlds(seed, Variants::default()))
    });
    same_walks_inside_the_driver("a replica that returns", |seed| {
        format!("{:?}", returning::walk(seed, Rules::CORRECT))
    });
    same_walks_inside_the_driver("a replica that returns to a leader that stands", |seed| {
        let ended = returning::walk_with_leaders_that_stand_still(seed, Rules::CORRECT);
        format!("{ended:?}")
    });
    for claim in [Claim::AddedBack, Claim::TakenInTheMove] {
        for ending in [Ending::Cut, Ending::Crash, Ending::Fed, Ending::Kept] {
            same_walks_inside_the_driver(&format!("{claim:?}, {ending:?}"), |seed| {
                format!(
                    "{:?}",
                    returning::claimed(seed, Rules::CORRECT, claim, ending)
                )
            });
        }
    }
    same_walks_inside_the_driver("a claim of a leader that stands", |seed| {
        format!("{:?}", returning::suspended(seed, Rules::CORRECT))
    });
}
