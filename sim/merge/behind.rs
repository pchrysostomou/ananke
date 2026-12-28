//! **Shape (b) of SHARD.md §10: one replica of the right range is behind.** The server that leads neither
//! range is cut off before the merge is asked for, and a client writes a key of the right range meanwhile. So
//! that server's replica of it stays below the freeze. The cut ends once the two others have come to the
//! end of the attempt, whichever that is. Then the server gets the left range's lead, and the client reads
//! its key there.
//!
//! The coordinator waits for every replica of the right range. This one never says that it is frozen, so the
//! attempt is given up at the end of the wait and the right range is freed. A coordinator that a majority
//! is enough for would complete it, and the server's left range would take in a right one without the write.
// D-267

use std::time::Duration;

use ananke_env::{ClientOp, ClientResult, TraceEvent};
use ananke_raft::apply::{Command, user_key};
use ananke_shard::client::{Cache, RangedRequest};
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::server::ServerConfig;
use bytes::Bytes;

use super::coordinated::{At, STUCK, WAIT, takes};
use super::{AGAIN, FAULTS, LEFT, Pair, RIGHT, Report, SLICE};
use crate::raft::{self, Scripted};
use crate::ranges::{NODES, fixture};
use crate::split::watch;

/// The key that one client writes while the server is cut off, and nobody else at any time.
pub const KEY: &str = "k2-behind";
/// Its value.
pub const VALUE: &str = "below the freeze";
/// The client that writes it, and the one that reads it.
const WRITER: u64 = 8;
const READER: u64 = 9;
/// How many clients carry one script out at most, one after the other. A write goes out once, a client waits
/// 60 ms for it, and the network loses one message of twenty. So about one client of four has no answer, though
/// it asks the leader. Ten were too few for a night: in 2 of 9,000 runs a writer needed eight.
const TRIES: usize = 40;

/// What a run left.
pub struct Behind {
    /// The run.
    pub run: Report,
    /// The server that was cut off.
    pub server: u64,
    /// What the reader got from the left range. `None` if it had no answer.
    pub read: Option<Option<Bytes>>,
    /// Whether the server that was cut off answered it.
    pub answered: bool,
    /// The attempt: the index of its begin in the left range's log.
    pub begun: u64,
}

/// What became of the right range once it had been let go.
#[derive(Clone, Copy, Debug, Default)]
pub struct Again {
    /// How many requests for its freeze went out for the same attempt after the abort had taken effect on
    /// a first server.
    pub asked: usize,
    /// How long no server had it free again, where it was frozen once more for that attempt.
    pub frozen: Option<Duration>,
}

impl Behind {
    /// Whether the attempt that was given up froze the right range once more. The coordinator that proposed
    /// the abort has nothing more to ask of that range but its `Unfreeze`. One that takes the left range over
    /// can ask for the freeze again, if it does not know yet that the attempt is over.
    ///
    /// The network can bring an earlier request twice or late. Such a copy freezes the range as well
    /// (SHARD.md §6), and is not counted as asked.
    #[must_use]
    pub fn again(&self) -> Again {
        let records = &self.run.records;
        let from = |which: &dyn Fn(&TraceEvent) -> bool, from: usize| {
            let found = records[from..].iter().position(|one| which(&one.event));
            found.map(|at| from + at)
        };
        let abort = |event: &TraceEvent| takes(At::GivenUp, event, self.begun);
        let asked = from(&abort, 0).map_or(0, |at| {
            (records[at..].iter())
                .filter(|record| asks_for_the_freeze(&record.event, self.begun))
                .count()
        });
        let freed = |event: &TraceEvent| matches!(event, TraceEvent::RangeUnfrozen { range: RIGHT, begun, .. } if *begun == self.begun);
        let first = from(&freed, 0);
        // The freezes behind the first `Unfreeze`, by their entry: a server that is late applies the first one still.
        let let_go = first.map(|at| match records[at].event {
            TraceEvent::RangeUnfrozen { subsumed, .. } => subsumed,
            _ => unreachable!("the record that was found"),
        });
        let frozen = |event: &TraceEvent| {
            matches!(event, TraceEvent::RangeSubsumed { range: RIGHT, begun, index, .. }
                if *begun == self.begun && Some(*index) > let_go)
        };
        let second = first.and_then(|at| from(&frozen, at));
        let over = second.and_then(|at| {
            let TraceEvent::RangeSubsumed { index: of, .. } = records[at].event else {
                unreachable!("the record that was found");
            };
            from(
                &|event| matches!(event, TraceEvent::RangeUnfrozen { range: RIGHT, subsumed, .. } if *subsumed == of),
                at,
            )
        });
        let end = records.last().map(|record| record.at);
        Again {
            asked,
            frozen: second.map(|at| {
                let until = over.map(|over| records[over].at).or(end);
                until
                    .expect("a run has records")
                    .duration_since(records[at].at)
            }),
        }
    }
}

/// Whether `event` is a request for the freeze of the attempt `begun` that goes out.
fn asks_for_the_freeze(event: &TraceEvent, begun: u64) -> bool {
    let TraceEvent::MessageSent { payload, .. } = event else {
        return false;
    };
    let decoded = RangedRequest::decode(payload.bytes().clone());
    decoded.is_ok_and(
        |one| matches!(one.request.command, Command::Subsume { begun: of, .. } if of == begun),
    )
}

/// One run on nodes with `variants`.
#[must_use]
pub fn behind(seed: u64, variants: RangeVariants) -> Behind {
    let config = |node| ServerConfig {
        merge_wait: Some(WAIT),
        range_variants: variants,
        ..fixture::config(node)
    };
    let mut pair = Pair::of(seed, FAULTS, 1..=NODES, config);
    pair.clients_work();
    pair.run_for(Duration::from_millis(300));
    let server = pair.one_is_down();
    let key = || Bytes::from_static(KEY.as_bytes());
    // A client waits 60 ms for a write. One that asks the server that is cut off first, which knows no leader,
    // mostly hears of its write too late, and ten in a row can. So the first send goes to the leader.
    let put = Scripted {
        op: ClientOp::Put {
            key: key(),
            value: Bytes::from_static(VALUE.as_bytes()),
        },
        first: Some(raft::leader_of_range(&pair.cluster.sim, RIGHT)),
    };
    pair.scripted(WRITER, &[put]);
    let from = pair.cluster.sim.trace_len();
    let begun = pair.asks();
    pair.freed(from, begun, 2);
    pair.cluster.sim.heal();
    pair.freed(from, begun, 3);
    pair.leads_next(server);
    let get = Scripted {
        op: ClientOp::Get { key: key() },
        first: Some(server),
    };
    let from = pair.cluster.sim.trace_len();
    let reader = pair.scripted(READER, &[get]);
    pair.run_for(Duration::from_secs(1));
    let answers = pair.cluster.sim.trace_from(from);
    let read = answers.iter().find_map(|record| match &record.event {
        TraceEvent::ClientReturn {
            client,
            result: ClientResult::Value(value),
            ..
        } if client >> 32 == reader => Some(value.clone()),
        _ => None,
    });
    let answered = answers.iter().any(|record| {
        matches!(&record.event, TraceEvent::RaftRead { server: by, range: LEFT, key: read, .. }
            if *by == server && (*read == key() || *read == user_key(KEY.as_bytes())))
    });
    Behind {
        run: pair.end(),
        server,
        read,
        answered,
        begun,
    }
}

impl Pair {
    /// A client on a node of its own carries out `script`, and the run goes on until the last operation of
    /// it has returned. A client gives an operation up that has no answer in time, and its script is over
    /// then. So another one carries the same out after a second: the first is `n`, and each next one has a
    /// number two higher, [`TRIES`] in all. Returns whose answer came.
    pub(super) fn scripted(&mut self, n: u64, script: &[Scripted]) -> u64 {
        for client in (n..).step_by(2).take(TRIES) {
            let at = self.cluster.sim.add_node();
            let from = self.cluster.sim.trace_len();
            let cache = Cache::seeded(&raft::node_descriptors());
            self.client(at, client, cache, Some(script.to_vec()));
            let long = Duration::from_secs(1);
            let mut open = script.len();
            let answered = watch(&mut self.cluster.sim, from, long, SLICE, |record| {
                if matches!(record.event, TraceEvent::ClientReturn { client: of, .. } if of >> 32 == client)
                {
                    open -= 1;
                }
                (open == 0).then_some(())
            });
            if answered.is_some() {
                return client;
            }
        }
        self.give_up("no client of the run had an answer")
    }

    /// The operator gives [`LEFT`]'s lead to `server`, again until it has it.
    pub(super) fn leads_next(&mut self, server: u64) {
        self.leads(LEFT, server);
    }

    /// The operator gives `range`'s lead to `server`, again until it has it.
    pub(super) fn leads(&mut self, range: u64, server: u64) {
        let limit = self.cluster.sim.now() + STUCK;
        while self.cluster.sim.now() < limit {
            if raft::leader_of_range(&self.cluster.sim, range) == server {
                return;
            }
            let from = self.cluster.sim.trace_len();
            self.send(range, Command::Transfer { to: server });
            watch(&mut self.cluster.sim, from, AGAIN * 3, SLICE, |record| {
                matches!(record.event, TraceEvent::RaftLeader { server: of, range: led, .. }
                    if of == server && led == range)
                .then_some(())
            });
        }
        self.give_up(&format!("server {server} never led range {range}"))
    }
}
