//! A client's write that the network brings late or twice around a split (SHARD.md §3; #327): three
//! directed runs, one for each way in which a refusal for the span can be true of a copy and say
//! nothing of the write.
//!
//! In each run the write takes effect in the left half, and its answer is lost. A second client
//! reads it and puts its own value. Then the range splits, and the key goes to the right half. Only
//! now a copy of the write reaches a server, which has applied the split and refuses it. A client
//! that takes this for its answer writes again in the right half, under a new number, and the
//! second client's value is gone: it reads the first one again, which no order of one write
//! explains. The rules that keep a client from it are `ananke_shard::once`'s.
//!
//! The copy is the network's own ([`Sim::copy_frames`], [`Sim::hold_frames`]), so its answer goes
//! where the write's own goes.
// D-249

use super::*;
use crate::raft::{ClientKeys, Cluster, Scripted, SharedStats, client_with};

/// The server that refuses the copy.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refuser {
    /// The one that proposed the write. The network brings it the write a second time.
    Proposer,
    /// A follower that the write was sent to first, and that named the leader. The network brings
    /// it that first send a second time.
    Follower,
    /// The one that the write was last sent to, the leader then. That send is late: the lead has
    /// moved to the follower that the write was sent to first, and there the first send, which
    /// comes a second time, took effect.
    LastTarget,
}

/// The client that puts the write: the first of the file's directed runs.
const WRITER: u64 = UNHELD_WRITER;
/// The client that reads the write and puts its own value, before the split.
const SECOND: u64 = 2;
/// The same client as [`SECOND`], after the write has ended: it reads.
const AFTER: u64 = 3;

/// How far the writer's clock is behind: its deadline, a constant of the sweeps' client, comes
/// after two seconds. So the split, and an election in the right half, fit before it.
const WRITER_DRIFT: i64 = -970_000;
/// Past the writer's deadline, from any moment before it.
const WRITER_RUN: Duration = Duration::from_millis(2_500);
/// Far shorter than a frame's shortest way, which is a millisecond, and far longer than the half a
/// microsecond in which a request leaves its socket.
const FINE: Duration = Duration::from_micros(100);
/// The most that one step may take.
const STEP: Duration = Duration::from_millis(500);

/// Client `n` of the sweeps, on `script`, from the bootstrap descriptors.
fn client(
    sim: &Sim,
    at: NodeId,
    n: u64,
    range_variants: RangeVariants,
    script: Vec<Scripted>,
) -> SharedStats {
    let stats = SharedStats::default();
    let env = sim.env(at);
    env.clone().spawn(
        "client",
        client_with(
            Cluster::Node,
            env,
            (n, NODES),
            stats.clone(),
            range_variants,
            ClientKeys {
                count: 1,
                name: |_| Bytes::from_static(LATE_COPY_KEY.as_bytes()),
                fallback: crate::ranges::range_of_key,
            },
            Cache::seeded(&crate::raft::node_descriptors()),
            Some(script),
        ),
    );
    stats
}

/// A put of `value` to the key that the split moves, or a get of it, first sent to `first`.
fn asks(value: Option<&'static str>, first: u64) -> Scripted {
    let key = Bytes::from_static(LATE_COPY_KEY.as_bytes());
    let op = match value {
        Some(value) => ClientOp::Put {
            key,
            value: Bytes::from_static(value.as_bytes()),
        },
        None => ClientOp::Get { key },
    };
    Scripted {
        op,
        first: Some(first),
    }
}

/// Runs `sim` until `stats` has `operations` that completed, for at most [`STEP`].
fn completes(sim: &mut Sim, stats: &SharedStats, operations: u64) -> bool {
    let limit = sim.now() + STEP;
    while lock(stats).completed < operations && sim.now() < limit {
        sim.run_for(CLIENT_SLICE);
    }
    lock(stats).completed == operations
}

/// Runs `sim` until a frame of the writer's to server `to`, sent at or after record `from`, is under
/// way: for at most [`STEP`] until its socket has taken it, and one step more. In some runs the
/// first step ends in the moment in which the socket writes the frame, which has not left it then.
/// The two steps together are shorter than any frame's way, so it has not arrived either.
fn leaves(sim: &mut Sim, from: usize, to: u64) -> bool {
    let taken = watch(sim, from, STEP, FINE, |record| {
        matches!(&record.event, TraceEvent::MessageSent { from, to: at, .. }
            if *from == client_addr(WRITER) && *at == server_addr(to))
        .then_some(())
    });
    sim.run_for(FINE);
    taken.is_some()
}

/// The run about `refuser`, for `seed` under `(range_variants, node)`, on the file's four nodes and
/// lossless network.
///
/// 1. The cluster settles. `L` is P's leader, and `F` the first of its followers.
/// 2. The writer puts [`LATE_COPY_KEY`], sent first to `L`, or to `F`, which names `L`. The network
///    keeps the late copy, and for [`Refuser::LastTarget`] the second send too, whose first one
///    then comes to `F` again once `F` leads P.
/// 3. The write takes effect in P, and the answer does not reach the writer.
/// 4. The second client reads it, and puts [`OVERWRITE_VALUE`].
/// 5. P splits at [`SPLIT_KEY`]. Every replica of P applies the split, and R elects.
/// 6. The network brings the late copy to the refuser. The run goes on past the writer's deadline,
///    and the second client reads the key.
///
/// The report's `leader` is the server that proposed the write, and `copied` says that the late
/// copy reached the refuser after it had applied the split.
#[must_use]
pub fn run(
    seed: u64,
    (range_variants, node): (RangeVariants, NodeVariants),
    refuser: Refuser,
) -> UnheldClient {
    let DirectedNodes {
        mut sim,
        nodes,
        clients,
        mut report,
    } = directed_nodes(
        seed,
        (range_variants, node),
        ClientCase::Twice(refuser),
        ClientNet::Lossless,
    );
    let writer = sim.add_node_with_clock(0, WRITER_DRIFT);
    // The header that `directed_nodes` took is from before the writer's node, so the run's own
    // export would not name that node or its clock.
    report.run = sim.run_header();
    let others = clients[1];
    let server = |id: u64| nodes[id as usize - 1];
    sim.run_for(SETTLE);
    let Some((leader, term)) = leader_and_term(&sim.trace(), PARENT) else {
        return unbuilt(report, &sim, format!("P had no leader after {SETTLE:?}"));
    };
    let follower = if leader == 1 { 2 } else { 1 };

    // The write, and the copy that the network keeps.
    let from = sim.trace_len();
    let first = match refuser {
        Refuser::Proposer => leader,
        Refuser::Follower | Refuser::LastTarget => follower,
    };
    let (proposer, late) = match refuser {
        Refuser::Proposer => (leader, leader),
        Refuser::Follower => (leader, follower),
        Refuser::LastTarget => (follower, leader),
    };
    if refuser != Refuser::LastTarget {
        // Where the follower proposes the write, it names the leader before that.
        sim.block(server(proposer), writer);
    }
    let stats = client(
        &sim,
        writer,
        WRITER,
        range_variants,
        vec![asks(Some("v1"), first)],
    );
    if !leaves(&mut sim, from, first) || sim.copy_frames(writer, server(first)) != 1 {
        return unbuilt(report, &sim, "the network has no copy of the write".into());
    }
    if refuser == Refuser::LastTarget {
        if !leaves(&mut sim, from, leader) || sim.hold_frames(writer, server(leader)) != 1 {
            return unbuilt(report, &sim, "the second send is not under way".into());
        }
        if !move_lead(&mut sim, others, (leader, follower), 1, term) {
            return unbuilt(report, &sim, "P's lead did not move".into());
        }
        sim.block(server(follower), writer);
        sim.release_frames(writer, server(follower));
    }

    // It takes effect in the left half, and the second client sees it.
    let proposed = watch(&mut sim, from, STEP, CLIENT_SLICE, |record| {
        match &record.event {
            TraceEvent::RaftProposed {
                server,
                range: PARENT,
                client: UNHELD_WRITER_PROCESS,
                seq: 0,
                index,
                term,
            } => Some((*server, *index, *term)),
            _ => None,
        }
    });
    let applied = proposed.and_then(|(by, at, in_term)| {
        watch(&mut sim, from, STEP, CLIENT_SLICE, |record| {
            matches!(&record.event, TraceEvent::RaftApply {
                server, range: PARENT, index, entry_term, effect: ApplyEffect::Applied, ..
            } if (*server, *index, *entry_term) == (by, at, in_term))
            .then_some(by)
        })
    });
    if applied != Some(proposer) {
        return unbuilt(
            report,
            &sim,
            format!("the write took effect through {applied:?} and not {proposer}"),
        );
    }
    report.leader = applied;
    let second = client(
        &sim,
        others,
        SECOND,
        range_variants,
        vec![asks(None, proposer), asks(Some(OVERWRITE_VALUE), proposer)],
    );
    if !completes(&mut sim, &second, 2) {
        return unbuilt(report, &sim, "the second client did not finish".into());
    }

    // The split lies between the write and its copy.
    let from = sim.trace_len();
    let env = sim.env(others);
    env.clone().spawn(
        "split",
        split_range(env, proposer, (PARENT, FIRST_GENERATION), SPLIT_KEY, 2),
    );
    let mut applied = Vec::new();
    let right = watch(&mut sim, from, STEP, CLIENT_SLICE, |record| {
        if let TraceEvent::RangeSplit {
            range: PARENT,
            right,
            ..
        } = &record.event
        {
            applied.push(record.node);
            return (applied.len() == 3).then_some(*right);
        }
        None
    });
    let leads = right.and_then(|right| {
        watch(&mut sim, from, STEP, CLIENT_SLICE, |record| {
            match &record.event {
                TraceEvent::RaftLeader { server, range, .. } if *range == right => Some(*server),
                _ => None,
            }
        })
    });
    let Some(leads) = leads else {
        return unbuilt(report, &sim, format!("{right:?} has no leader"));
    };
    sim.run_for(FOLLOWS);

    // The copy comes, and its answer can reach the writer.
    sim.heal();
    let from = sim.trace_len();
    if sim.release_frames(writer, server(late)) != 1 {
        return unbuilt(report, &sim, "no copy was kept".into());
    }
    report.copied = watch(&mut sim, from, STEP, CLIENT_SLICE, |record| {
        matches!(&record.event, TraceEvent::MessageDelivered { from, to, .. }
            if *from == client_addr(WRITER) && *to == server_addr(late))
        .then_some(())
    })
    .is_some()
        && applied.contains(&Some(server(late)));
    sim.run_for(WRITER_RUN);
    let after = client(&sim, others, AFTER, range_variants, vec![asks(None, leads)]);
    if !completes(&mut sim, &after, 1) {
        return unbuilt(report, &sim, "the last read did not finish".into());
    }
    report.stats = [lock(&stats).clone(), lock(&second).clone()];
    report.records = sim.trace();
    report
}
