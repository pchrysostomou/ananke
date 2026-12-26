//! A small generator of legal records: what three nodes trace that hold every range between
//! them, for `sim/tests/steps.rs`. It writes what the checks of the Raft layer and of the range
//! layer read of ranges that elect, commit, serve, split and start again, and leaves out
//! everything else.

use ananke_env::{
    ApplyEffect, ClientOp, MetaDescriptor, NodeId, RangeCause, RangeState, RecoveredAs, TraceEvent,
};
use ananke_raft::apply::user_key;
use ananke_raft::store::KeyPrefix;
use bytes::Bytes;

/// The first id of the block that a range's leader takes the id of the right half from.
const BLOCKS: u64 = 1_000_000;
/// How many ids a block has.
const BLOCK: u64 = 8;

/// The range that `range` splits off, and the parent of a range that was split off.
fn right_of(range: u64) -> u64 {
    BLOCKS + BLOCK * range
}

/// The term of the last entry that `range` holds once all have split: a right half begins on
/// a floor of term 1.
fn last_term(range: u64) -> u64 {
    if range < BLOCKS { 2 } else { 1 }
}

/// The key that `range` starts with and writes, and the one that its right half does.
fn key_of(range: u64) -> Bytes {
    let place = if range < BLOCKS {
        2 * range
    } else {
        2 * ((range - BLOCKS) / BLOCK) + 1
    };
    Bytes::copy_from_slice(&place.to_be_bytes())
}

/// The nodes. Each holds a replica of every range.
const NODES: [u64; 3] = [1, 2, 3];

/// What kind of record `event` is: its name, and for a snapshot whether the replica took it or
/// was given it.
pub fn kind(event: &TraceEvent) -> String {
    if let TraceEvent::RaftSnapshot { taken, .. } = event {
        return format!(
            "RaftSnapshot {}",
            if *taken { "taken" } else { "installed" }
        );
    }
    let said = format!("{event:?}");
    let name = said.split([' ', '{', '(']).next();
    name.unwrap_or_default().to_owned()
}

/// A run of `ranges` ranges, each of which commits `entries` entries under its first leader.
pub struct Run {
    ranges: u64,
    entries: u64,
    records: Vec<(Option<u64>, TraceEvent)>,
}

impl Run {
    pub fn new(ranges: u64, entries: u64) -> Self {
        Self {
            ranges,
            entries,
            records: Vec::new(),
        }
    }

    /// The records said so far, for a run that a test writes by hand.
    pub fn said(self) -> Vec<(Option<u64>, TraceEvent)> {
        self.records
    }

    pub fn say(&mut self, node: u64, event: TraceEvent) {
        self.records.push((Some(node), event));
    }

    /// The first leader of `range`, the second one, and the node that leads it never.
    fn cast(range: u64) -> [u64; 3] {
        [0, 1, 2].map(|place| NODES[usize::try_from((range + place) % 3).expect("below three")])
    }

    /// What `range` covers: from its first key to that of the range after it, or to that of its
    /// right half once it has split.
    fn span(range: u64, split: bool) -> (Bytes, Bytes) {
        let end = match (range < BLOCKS, split) {
            (true, true) => key_of(right_of(range)),
            (true, false) => key_of(range + 1),
            (false, _) => key_of((range - BLOCKS) / BLOCK + 1),
        };
        (user_key(&key_of(range)), user_key(&end))
    }

    pub fn created(&mut self, node: u64, range: u64, run: u64, floor: (u64, u64)) {
        let cause = if floor.0 == 0 {
            RangeCause::Bootstrap
        } else {
            RangeCause::Snapshot
        };
        self.created_by(cause, node, range, run, floor);
    }

    /// A range is created with its first span, or with the one it has since the splits.
    fn created_by(
        &mut self,
        cause: RangeCause,
        node: u64,
        range: u64,
        run: u64,
        floor: (u64, u64),
    ) {
        let incarnation = run * 1_000_000_000 + range * 10 + node;
        let first = cause == RangeCause::Bootstrap;
        let (start, end) = Self::span(range, !first);
        let parent = (cause == RangeCause::Split).then(|| (range - BLOCKS) / BLOCK);
        self.say(
            node,
            TraceEvent::RangeCreated {
                range,
                cause,
                parent,
                start,
                end,
                generation: if first { 1 } else { 2 },
                voters: NODES.to_vec(),
                floor_index: floor.0,
                floor_term: floor.1,
                incarnation,
            },
        );
        self.recovered(node, range, incarnation, floor);
    }

    /// `node` says which ranges it starts with.
    fn restated(&mut self, node: u64, run: u64, ranges: Vec<u64>) {
        let run = run * 10 + node;
        let departed = Vec::new();
        self.say(
            node,
            TraceEvent::RangesRestated {
                ranges,
                run,
                departed,
            },
        );
    }

    /// The descriptor of `range` since the splits, as `node` has it applied at `index`.
    fn described(&mut self, node: u64, range: u64, index: u64) {
        let (start, end) = Self::span(range, true);
        self.say(
            node,
            TraceEvent::RangeDescriptor {
                range,
                index,
                applied: index,
                start,
                end,
                generation: 2,
                voters: NODES.to_vec(),
                state: RangeState::Live,
            },
        );
    }

    /// The three replicas of the meta range apply an entry that names `ranges`.
    fn named(&mut self, index: u64, generation: u64, ranges: &[u64]) {
        let named = |range: &u64| {
            let (start, end) = Self::span(*range, generation > 1);
            MetaDescriptor {
                range: *range,
                won: vec![(start.clone(), end.clone())],
                start,
                end,
                generation,
                voters: NODES.to_vec(),
            }
        };
        let descriptors: Vec<_> = ranges.iter().map(named).collect();
        for node in NODES {
            let descriptors = descriptors.clone();
            self.say(node, TraceEvent::MetaApplied { index, descriptors });
        }
    }

    /// A client reads a key of `range`: it is told of a newer descriptor and asks again.
    fn asked(&mut self, range: u64, leader: u64, applied: u64) {
        let (client, seq, node) = (range, 1, 9);
        let key = key_of(range);
        let op = ClientOp::Get { key: key.clone() };
        self.say(node, TraceEvent::ClientInvoke { client, seq, op });
        let sent = |generation| TraceEvent::ClientSend {
            client,
            seq,
            range,
            generation,
            to: leader,
            invoked: 1,
        };
        self.say(node, sent(0));
        let (start, end) = Self::span(range, false);
        let descriptors = vec![(range, 1, start, end)];
        self.say(
            node,
            TraceEvent::ClientMismatch {
                client,
                seq,
                descriptors,
            },
        );
        self.say(node, sent(1));
        self.say(
            leader,
            TraceEvent::RaftRead {
                server: leader,
                range,
                index: applied,
                lease: false,
                key,
                applied,
            },
        );
    }

    /// `leader` commits the split of `range` at `index` in `term`, and all three apply it.
    fn split(&mut self, range: u64, term: u64, leader: u64, index: u64) {
        let right = right_of(range);
        for node in NODES {
            let leased = TraceEvent::RangeIdsLeased {
                node: leader,
                run: 10 + leader,
                first: right,
                last: right + BLOCK - 1,
                index: range,
            };
            self.say(node, leased);
        }
        let of = std::iter::once(leader).chain(NODES.into_iter().filter(|n| *n != leader));
        for node in of.clone() {
            self.append(node, range, index, term);
        }
        for server in of {
            let commit = TraceEvent::RaftCommit {
                server,
                range,
                term,
                index,
            };
            self.say(server, commit);
            let split = TraceEvent::RangeSplit {
                range,
                right,
                key: user_key(&key_of(right)),
                index,
            };
            self.say(server, split);
            self.described(server, range, index);
            self.created_by(
                RangeCause::Split,
                server,
                right,
                1,
                (index, last_term(right)),
            );
            let apply = TraceEvent::RaftApply {
                server,
                range,
                index,
                entry_term: term,
                hash: range * 1_000_003 + index * 101 + term,
                key: None,
                effect: ApplyEffect::Took,
            };
            self.say(server, apply);
        }
        self.named(self.ranges + range, 2, &[range, right]);
    }

    fn recovered(&mut self, node: u64, range: u64, incarnation: u64, last: (u64, u64)) {
        let config = TraceEvent::RaftConfig {
            server: node,
            range,
            index: 0,
            old: NODES.to_vec(),
            new: Vec::new(),
            joint: false,
            learners: Vec::new(),
        };
        self.say(node, config);
        let recovered = TraceEvent::RaftRecovered {
            server: node,
            range,
            term: last.1,
            applied: last.0,
            last_index: last.0,
            incarnation,
            state: RecoveredAs::Neither,
        };
        self.say(node, recovered);
        self.term(node, range, last.1, "follower");
    }

    fn term(&mut self, server: u64, range: u64, term: u64, role: &'static str) {
        let received = None;
        self.say(
            server,
            TraceEvent::RaftTerm {
                server,
                range,
                term,
                role,
                received,
            },
        );
    }

    /// `leader` wins `term` with the vote of `voter`.
    pub fn elected(&mut self, range: u64, term: u64, leader: u64, voter: u64, last_index: u64) {
        self.term(leader, range, term, "candidate");
        self.term(voter, range, term, "follower");
        let vote = TraceEvent::RaftVote {
            server: voter,
            range,
            term,
            candidate: leader,
            granted: true,
            pre: false,
        };
        self.say(voter, vote);
        self.term(leader, range, term, "leader");
        self.say(
            leader,
            TraceEvent::RaftLeader {
                server: leader,
                range,
                term,
                last_index,
            },
        );
    }

    pub fn append(&mut self, server: u64, range: u64, index: u64, entry_term: u64) {
        let hash = range * 1_000_003 + index * 101 + entry_term;
        self.say(
            server,
            TraceEvent::RaftAppend {
                server,
                range,
                index,
                entry_term,
                hash,
            },
        );
    }

    /// `leader` appends `index` in `term`, the two others take it, and all three commit and
    /// apply it.
    fn committed(&mut self, range: u64, term: u64, leader: u64, index: u64) {
        for node in std::iter::once(leader).chain(NODES.into_iter().filter(|n| *n != leader)) {
            self.append(node, range, index, term);
        }
        for server in std::iter::once(leader).chain(NODES.into_iter().filter(|n| *n != leader)) {
            self.say(
                server,
                TraceEvent::RaftCommit {
                    server,
                    range,
                    term,
                    index,
                },
            );
            let hash = range * 1_000_003 + index * 101 + term;
            let apply = TraceEvent::RaftApply {
                server,
                range,
                index,
                entry_term: term,
                hash,
                key: Some(key_of(range)),
                effect: ApplyEffect::Applied,
            };
            self.say(server, apply);
        }
    }

    /// The records. Every replica is made and every range elects a leader, which commits its
    /// entries, one range after the other at each index, and serves a read. One replica of each
    /// range takes a snapshot. The leader appends an entry that nobody else has, another node
    /// wins the next term, and the first one cuts its entry. The new leader splits the range.
    /// Then node 1 crashes and starts again, and node 2 loses its store, starts with nothing and
    /// is given a snapshot of every range.
    pub fn records(mut self) -> Vec<(Option<u64>, TraceEvent)> {
        let last = self.entries;
        let first: Vec<u64> = (1..=self.ranges).collect();
        let split: Vec<u64> = first.iter().map(|&range| right_of(range)).collect();
        for node in NODES {
            for &range in &first {
                self.created(node, range, 1, (0, 0));
            }
            self.restated(node, 1, first.clone());
        }
        for &range in &first {
            let [leader, voter, _] = Self::cast(range);
            self.elected(range, 1, leader, voter, 0);
            self.named(range, 1, &[range]);
        }
        for index in 1..=last {
            for &range in &first {
                self.committed(range, 1, Self::cast(range)[0], index);
            }
        }
        for &range in &first {
            let [first, second, third] = Self::cast(range);
            self.asked(range, first, last);
            let taken = TraceEvent::RaftSnapshot {
                server: third,
                range,
                last_index: last,
                last_term: 1,
                taken: true,
            };
            self.say(third, taken);
            self.append(first, range, last + 1, 1);
            self.elected(range, 2, second, third, last);
            self.term(first, range, 2, "follower");
            let cut = TraceEvent::RaftTruncate {
                server: first,
                range,
                from_index: last + 1,
            };
            self.say(first, cut);
            self.committed(range, 2, second, last + 1);
            self.split(range, 2, second, last + 2);
        }
        let node = NodeId::new(1);
        self.say(1, TraceEvent::NodeCrashed { node });
        let both = [first, split].concat();
        for &range in &both {
            self.recovered(
                1,
                range,
                1_000_000_000 + range * 10 + 1,
                (last + 2, last_term(range)),
            );
            self.described(1, range, last + 2);
        }
        self.restated(1, 2, both.clone());
        let reason = "the store is lost".to_owned();
        self.say(2, TraceEvent::RaftRefused { server: 2, reason });
        self.restated(2, 2, Vec::new());
        for &range in &both {
            let (start, end) = Self::span(range, true);
            let log = KeyPrefix::group(range).span();
            let switch = TraceEvent::SpanInstalled {
                manifest: range,
                spans: vec![(log.start, log.end), (start.clone(), end.clone())],
                seq: range,
                removed: Vec::new(),
                rewritten: Vec::new(),
                added: vec![(range, start, end)],
                repair: None,
            };
            self.say(2, switch);
            self.created(2, range, 2, (last + 2, last_term(range)));
            let given = TraceEvent::RaftSnapshot {
                server: 2,
                range,
                last_index: last + 2,
                last_term: last_term(range),
                taken: false,
            };
            self.say(2, given);
        }
        self.records
    }
}
