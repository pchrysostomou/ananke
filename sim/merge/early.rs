//! **An operator asks a server for a change of voters as soon as it is elected** (SHARD.md §6, §8's check 22). It has
//! applied nothing of its own term yet, so it does not know what stands in its log above its last apply.
//!
//! Node 2 leads the right range and crashes. Once another server leads that range, nobody's answer gets to it any
//! more, so nothing of its term commits. The operator asks it at once to leave node 2 out, which it can carry out
//! with the server that is left.
//!
//! The range is a plain one, or it has been frozen and its next leader does not know: node 2 crashes when the freeze is
//! on its own disk and on another one. So that is committed, and no replica has applied it. The next leader has it
//! in its log and holds the range for a live one. The range layer goes by that and lets the change pass, so the
//! core's rule is all that is left.
// D-285

use std::collections::BTreeSet;
use std::time::Duration;

use ananke_env::TraceEvent;
use ananke_raft::apply::Command;
use ananke_raft::client::Reply;
use ananke_raft::core::{RaftConfig, Variants};
use ananke_shard::server::ServerConfig;

use super::placed::OWNER;
use super::{BY_HAND, FINE, Pair, RIGHT, Report};
use crate::raft;
use crate::ranges::fixture;

/// How long the new leader has for its word: the request and the answer take 10 ms each at most, and its check of the
/// quorum ends its office no sooner than 100 ms after the election.
const SAYS: Duration = Duration::from_millis(60);

/// What a run left.
pub struct Early {
    /// The run.
    pub run: Report,
    /// The right range's next leader, which the operator asked.
    pub next: u64,
    /// The term that it leads in.
    pub term: u64,
    /// How many records the trace had once it led.
    pub office: usize,
    /// How many it had once that server had refused the change or taken it.
    pub said: usize,
    /// The refusal.
    pub answer: Option<Reply>,
    /// The index of the freeze, on a run that has one.
    pub freeze: Option<u64>,
}

/// One run on nodes whose cores have `cores`, on a right range that is `frozen` or plain.
#[must_use]
pub fn early(seed: u64, cores: Variants, frozen: bool) -> Early {
    let mut pair = Pair::placed_as(seed, 1, |node| {
        let config = fixture::config(node);
        ServerConfig {
            raft: RaftConfig {
                variants: cores,
                ..config.raft
            },
            range_variants: BY_HAND,
            ..config
        }
    });
    let attempt = frozen.then(|| pair.begin());
    let freeze = attempt.map(|begun| pair.freezes_unawares(begun));
    let crashed = pair.cluster.sim.trace_len();
    let owner = pair.cluster.node(OWNER).0;
    pair.cluster.sim.crash(owner);
    let (next, term) = pair.finely(
        crashed,
        "the right range's next leader",
        |record| match record.event {
            TraceEvent::RaftLeader {
                server,
                range: RIGHT,
                term,
                ..
            } => Some((server, term)),
            _ => None,
        },
    );
    let office = pair.cluster.sim.trace_len();
    // Node 1 or node 3, and the other one.
    let other = 4 - next;
    let [leader, silent] = [next, other].map(|server| pair.cluster.node(server).0);
    pair.cluster.sim.block(silent, leader);
    let voters = vec![next.min(other), next.max(other)];
    let to = raft::server_addr(next);
    let (_, answer) = (pair.cluster).send_at(RIGHT, Command::Change { voters }, to);
    let limit = pair.cluster.sim.now() + SAYS;
    loop {
        let from = pair.cluster.sim.trace_len();
        pair.run_for(FINE);
        let took = (pair.cluster.sim.trace_from(from).iter()).any(|record| {
            matches!(
                record.event,
                TraceEvent::RaftChangeAccepted { range: RIGHT, .. }
            )
        });
        if took || answer.lock().unwrap().is_some() {
            break;
        }
        if pair.cluster.sim.now() >= limit {
            pair.give_up(&format!("server {next} said nothing within {SAYS:?}"));
        }
    }
    let said = pair.cluster.sim.trace_len();
    let answer = answer.lock().unwrap().clone();
    pair.cluster.sim.heal();
    pair.start_again(OWNER);
    pair.run_for(Duration::from_secs(1));
    // A range that has lost a voter does not end the attempt on three nodes.
    if let (Some(begun), Some(index), true) = (attempt, freeze, cores.is_correct()) {
        pair.abort(begun);
        pair.unfreeze(begun, index);
    }
    Early {
        run: pair.end(),
        next,
        term,
        office,
        said,
        answer,
        freeze,
    }
}

impl Pair {
    /// `Subsume` for the attempt `begun` in [`RIGHT`]'s log, on two disks and applied by nobody. Returns its
    /// index.
    fn freezes_unawares(&mut self, begun: u64) -> u64 {
        let from = self.cluster.sim.trace_len();
        let command = self.freezes(begun);
        self.send(RIGHT, command);
        let index = self.finely(from, "the freeze in node 2's log", |record| {
            match record.event {
                // The numbers of the clients at work begin at 1 << 32.
                TraceEvent::RaftProposed {
                    server: OWNER,
                    range: RIGHT,
                    client,
                    index,
                    ..
                } if client >> 32 == 0 => Some(index),
                _ => None,
            }
        });
        let mut disks = BTreeSet::new();
        self.finely(from, "the freeze on two disks", |record| {
            if let TraceEvent::RaftAppend {
                server,
                range: RIGHT,
                index: at,
                ..
            } = record.event
                && at == index
            {
                disks.insert(server);
            }
            (disks.len() == 2).then_some(())
        });
        index
    }
}
