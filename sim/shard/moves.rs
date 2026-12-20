//! Replica replacements in the ordinary sharded client and fault workload.

use std::io;

use super::*;
use ananke_env::RebalancePhase;
use ananke_shard::movement::{MoveDriver, MoveStart};

/// Add one action at a seeded instant in the faults' span.
pub(super) fn draw(seed: u64, schedule: &mut Schedule) {
    let mut draw = moirae_sched::stream(seed, "shard-moves");
    let span = u64::try_from(schedule.faults_span().as_millis()).expect("short schedule");
    schedule.actions.push(Action {
        at: Duration::from_millis(draw.below(span.max(1))),
        kind: ActionKind::Move,
        range: draw.below(KEYS),
        pick: draw.below(1 << 16),
        load: Load::Clients,
    });
    schedule.actions.sort_by_key(|action| action.at);
}

pub(super) async fn run<E: Environment>(
    env: E,
    n: u64,
    action: Action,
    variants: RangeVariants,
    stats: Driver,
) {
    let result = replace(&env, n, action, variants, &stats).await;
    lock(&stats).outstanding -= 1;
    result.expect("move operator transport or encoding error");
}

async fn replace<E: Environment>(
    env: &E,
    n: u64,
    action: Action,
    variants: RangeVariants,
    stats: &Driver,
) -> io::Result<()> {
    // Every action has its own socket and client id. The address block is the
    // regular admins' low block, indexed by the same unique action number.
    let roots = (1..=BOOTSTRAP)
        .map(|id| (ServerId(id), server_addr(id)))
        .collect();
    let mut operator = MoveDriver::bind(
        env.clone(),
        admin_addr(n),
        (94 << 32) | n,
        roots,
        Duration::from_millis(150),
    )
    .await?
    .with_variants(variants);
    let Some(initial) = operator.range_for_key(key(action.range)).await? else {
        return Ok(());
    };
    let incoming: Vec<_> = (1..=NODES)
        .map(ServerId)
        .filter(|id| !initial.voters.contains(id))
        .collect();
    if initial.voters.is_empty() || incoming.is_empty() {
        return Ok(());
    }
    let from = initial.voters[action.pick as usize % initial.voters.len()];
    let to = incoming[(action.pick as usize / initial.voters.len()) % incoming.len()];
    if to.0 > BOOTSTRAP && !operator.register_node(to, server_addr(to.0)).await? {
        return Ok(());
    }
    let MoveStart::Started(mut attempt) = operator
        .begin(&initial, from, to, Duration::from_secs(2))
        .await?
    else {
        return Ok(());
    };
    lock(stats).moves_begun += 1;
    loop {
        match operator.poll(&mut attempt).await? {
            RebalancePhase::Began => env.clock().sleep(Duration::from_millis(40)).await,
            RebalancePhase::Done => {
                lock(stats).moves_done += 1;
                return Ok(());
            }
            RebalancePhase::Abandoned => {
                lock(stats).moves_abandoned += 1;
                return Ok(());
            }
            other => return Err(io::Error::other(format!("unknown move phase {other:?}"))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn sharded_replay_recognizes_every_server_and_excludes_client_sockets() {
        for id in 1..=NODES {
            assert_eq!(raft::server_of(server_addr(id)), Some(id));
            assert_eq!(raft::server_of(admin_addr(id)), None);
            assert_eq!(raft::server_of(raft::client_addr(id)), None);
        }
        let mut wrong_port = server_addr(5);
        wrong_port.set_port(7001);
        assert_eq!(raft::server_of(wrong_port), None);
        assert_eq!(raft::server_of(server_addr(0)), None);
    }
}
