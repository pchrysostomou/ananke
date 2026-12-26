//! A small generator of legal records: what three nodes trace that hold every range between
//! them, for `sim/tests/steps.rs`. It writes what the checks of the Raft layer and of the range
//! layer read of ranges that elect, commit, serve, split, start again and move a replica, and
//! leaves out everything else.

use ananke_env::{
    ApplyEffect, ClientOp, MetaDescriptor, NodeId, RangeCause, RangeRemovedCause, RangeState,
    RebalancePhase, RecoveredAs, RemovalKept, TraceEvent,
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
/// The node that joins with nothing, and to which a range moves a replica.
const JOINS: u64 = 4;
/// The node whose operator asks for the moves.
const OPERATOR: u64 = 5;
/// The server that says nothing, to which each range was to move a replica first.
const SILENT: u64 = 6;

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
    /// How often node 3 starts again before any range has a leader.
    starts: u64,
    records: Vec<(Option<u64>, TraceEvent)>,
}

impl Run {
    pub fn new(ranges: u64, entries: u64) -> Self {
        Self {
            ranges,
            entries,
            starts: 0,
            records: Vec::new(),
        }
    }

    /// The same run, in which node 3 crashes and starts again `starts` times before any range has
    /// a leader.
    pub fn starting(self, starts: u64) -> Self {
        Self { starts, ..self }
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
        self.described_as(node, range, index, true);
    }

    /// The same, or the first descriptor of `range`.
    fn described_as(&mut self, node: u64, range: u64, index: u64, split: bool) {
        let (start, end) = Self::span(range, split);
        self.say(
            node,
            TraceEvent::RangeDescriptor {
                range,
                index,
                applied: index,
                start,
                end,
                generation: if split { 2 } else { 1 },
                voters: NODES.to_vec(),
                state: RangeState::Live,
            },
        );
    }

    /// What the meta range holds of `range`.
    fn meta(range: u64, generation: u64, split: bool, voters: &[u64]) -> MetaDescriptor {
        let (start, end) = Self::span(range, split);
        MetaDescriptor {
            range,
            won: vec![(start.clone(), end.clone())],
            start,
            end,
            generation,
            voters: voters.to_vec(),
        }
    }

    /// The three replicas of the meta range apply an entry that writes `descriptors`.
    fn named(&mut self, index: u64, descriptors: &[MetaDescriptor]) {
        for node in NODES {
            let descriptors = descriptors.to_vec();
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

    /// The run that `node` is in once the ranges have leaders, as its last start named it.
    fn run_of(&self, node: u64) -> u64 {
        let run = if node == 3 && self.starts > 0 {
            self.starts + 2
        } else {
            1
        };
        run * 10 + node
    }

    /// `leader` commits the split of `range` at `index` in `term`, and all three apply it.
    fn split(&mut self, range: u64, term: u64, leader: u64, index: u64) {
        let right = right_of(range);
        for node in NODES {
            let leased = TraceEvent::RangeIdsLeased {
                node: leader,
                run: self.run_of(leader),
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
        let both = [range, right].map(|range| Self::meta(range, 2, true, &NODES));
        self.named(self.ranges + range, &both);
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

    /// Every replica is made and every range elects a leader, which commits its entries, one range
    /// after the other at each index. Gives back the ranges.
    fn begun(&mut self) -> Vec<u64> {
        let ranges: Vec<u64> = (1..=self.ranges).collect();
        for node in NODES {
            for &range in &ranges {
                self.created(node, range, 1, (0, 0));
            }
            self.restated(node, 1, ranges.clone());
        }
        for run in (0..self.starts).map(|start| start + 3) {
            let node = NodeId::new(3);
            self.say(3, TraceEvent::NodeCrashed { node });
            for &range in &ranges {
                self.recovered(3, range, run * 1_000_000_000 + range * 10 + 3, (0, 0));
                self.described_as(3, range, 0, false);
            }
            self.restated(3, run, ranges.clone());
        }
        for &range in &ranges {
            let [leader, voter, _] = Self::cast(range);
            self.elected(range, 1, leader, voter, 0);
            self.named(range, &[Self::meta(range, 1, false, &NODES)]);
        }
        for index in 1..=self.entries {
            for &range in &ranges {
                self.committed(range, 1, Self::cast(range)[0], index);
            }
        }
        ranges
    }

    /// The records of a run in which node 4 starts with nothing and every range, one after the
    /// other, moves the replica there of the node that leads it never. The operator tried a server
    /// that says nothing first, and the leader gave that change up.
    pub fn moves(mut self) -> Vec<(Option<u64>, TraceEvent)> {
        let ranges = self.begun();
        self.restated(JOINS, 1, Vec::new());
        for range in ranges {
            self.given_up(range);
            self.moved(range);
        }
        self.records
    }

    /// The records of a run in which the ranges go in pairs, and in each pair the left one begins
    /// two merges with the right one. The right one is frozen for each, and each is given up.
    // D-NNN
    pub fn attempts(mut self) -> Vec<(Option<u64>, TraceEvent)> {
        for &[range, right] in self.begun().as_chunks::<2>().0 {
            self.given_up_twice(range, right);
        }
        self.records
    }

    /// The same run, but that the left range of each pair then begins again and takes the right
    /// one in, before the next pair begins. The entry that merges removes the right one's replica
    /// on each node. At the end node 3 starts again, with its marks of the ranges that are gone.
    // D-NNN
    pub fn merges(mut self) -> Vec<(Option<u64>, TraceEvent)> {
        let begun = self.entries + 5;
        let ranges = self.begun();
        let pairs = ranges.as_chunks::<2>().0;
        for &[range, right] in pairs {
            self.given_up_twice(range, right);
            self.frozen(range, right, begun);
            let merged = TraceEvent::RangeMerged {
                range,
                right,
                begun,
                index: begun + 1,
                right_index: begun,
                right_generation: 1,
                right_applied: begun,
            };
            let grown = (right + 1, 2, RangeState::Live);
            self.took(range, begun + 1, Some(merged), &grown);
        }
        let node = NodeId::new(3);
        self.say(3, TraceEvent::NodeCrashed { node });
        for &[range, right] in pairs {
            self.recovered(3, range, 2_000_000_000 + range * 10 + 3, (begun + 1, 1));
            self.holds(3, range, begun + 1, &(right + 1, 2, RangeState::Live));
        }
        let started = TraceEvent::RangesRestated {
            ranges: pairs.iter().map(|[range, _]| *range).collect(),
            run: 23,
            departed: pairs.iter().map(|[_, right]| (*right, u64::MAX)).collect(),
        };
        self.say(3, started);
        self.records
    }

    fn given_up_twice(&mut self, range: u64, right: u64) {
        for begun in [self.entries + 1, self.entries + 3] {
            self.frozen(range, right, begun);
            self.merge_given_up(range, right, begun);
        }
    }

    /// `range` begins an attempt at `begun`, and `right` is frozen for it at the same index of its
    /// own log.
    fn frozen(&mut self, range: u64, right: u64, begun: u64) {
        let merging = RangeState::Merging {
            right,
            right_generation: 1,
            begun,
        };
        self.took(range, begun, None, &(range + 1, 1, merging));
        let subsumed = TraceEvent::RangeSubsumed {
            range: right,
            into: range,
            begun,
            index: begun,
            generation: 1,
            voters: NODES.to_vec(),
        };
        let frozen = RangeState::Subsumed {
            into: range,
            into_start: user_key(&key_of(range)),
            begun,
            index: begun,
        };
        self.took(right, begun, Some(subsumed), &(right + 1, 1, frozen));
    }

    /// `range` gives the attempt at `begun` up, and then `right` is let go.
    fn merge_given_up(&mut self, range: u64, right: u64, begun: u64) {
        let index = begun + 1;
        let aborted = TraceEvent::RangeMergeAborted {
            range,
            right,
            begun,
            index,
        };
        self.took(
            range,
            index,
            Some(aborted),
            &(range + 1, 1, RangeState::Live),
        );
        let unfrozen = TraceEvent::RangeUnfrozen {
            range: right,
            from: range,
            begun,
            subsumed: begun,
            index,
        };
        self.took(
            right,
            index,
            Some(unfrozen),
            &(right + 1, 1, RangeState::Live),
        );
    }

    /// `node` says that it has `range`, by the entry at `index`, up to the first key of another
    /// one, at a generation and in a state.
    fn holds(
        &mut self,
        node: u64,
        range: u64,
        index: u64,
        (end, generation, state): &(u64, u64, RangeState),
    ) {
        let descriptor = TraceEvent::RangeDescriptor {
            range,
            index,
            applied: index,
            start: user_key(&key_of(range)),
            end: user_key(&key_of(*end)),
            generation: *generation,
            voters: NODES.to_vec(),
            state: state.clone(),
        };
        self.say(node, descriptor);
    }

    /// Every replica of `range` applies the entry at `index`, says `of` it, and has the range as
    /// `held` says. If the entry merges, its node gives up its replica of the right range first.
    fn took(
        &mut self,
        range: u64,
        index: u64,
        of: Option<TraceEvent>,
        held: &(u64, u64, RangeState),
    ) {
        for server in Self::cast(range) {
            self.append(server, range, index, 1);
        }
        for server in Self::cast(range) {
            self.commit(server, range, index, 1);
            if let Some(of) = &of {
                self.say(server, of.clone());
            }
            if let Some(TraceEvent::RangeMerged { right, .. }) = of {
                let removed = TraceEvent::RangeRemoved {
                    range: right,
                    generation: 1,
                    incarnation: 1_000_000_000 + right * 10 + server,
                    cause: RangeRemovedCause::Merged,
                    kept: None,
                };
                self.say(server, removed);
            }
            self.holds(server, range, index, held);
            let apply = TraceEvent::RaftApply {
                server,
                range,
                index,
                entry_term: 1,
                hash: range * 1_000_003 + index * 101 + 1,
                key: None,
                effect: ApplyEffect::Took,
            };
            self.say(server, apply);
        }
    }

    /// The records of a run that the check on how evenly the cluster is loaded judges from the third
    /// node's registration on. Each range then has another leader and the first one again, and one of
    /// its replicas goes and comes back, so no node is ever off the mean by more than one. At the end
    /// node 1 crashes, says what it has and loses its store.
    pub fn balanced(mut self) -> Vec<(Option<u64>, TraceEvent)> {
        let last = self.entries;
        let ranges = self.begun();
        self.say(1, TraceEvent::NodeAdded { node: 3 });
        for &range in &ranges {
            let [first, second, third] = Self::cast(range);
            for (term, leader) in [(2, second), (3, first)] {
                self.term(first + second - leader, range, term, "follower");
                self.elected(range, term, leader, third, last);
            }
            let removed = TraceEvent::RangeRemoved {
                range,
                generation: 1,
                incarnation: 1_000_000_000 + range * 10 + third,
                cause: RangeRemovedCause::Collected,
                kept: None,
            };
            self.say(third, removed);
            self.created(third, range, 2, (last, 1));
        }
        let node = NodeId::new(1);
        self.say(1, TraceEvent::NodeCrashed { node });
        self.restated(1, 2, ranges);
        let reason = "the store is lost".to_owned();
        self.say(1, TraceEvent::RaftRefused { server: 1, reason });
        self.records
    }

    /// `range` was to move a replica to a server that never answers (D-245): the leader takes the
    /// change, hears nothing of the server for as long as it waits, and gives the change up.
    fn given_up(&mut self, range: u64) {
        let [leader, voter, from] = Self::cast(range);
        let mut voters = vec![leader, voter, SILENT];
        voters.sort_unstable();
        let phase = |phase| TraceEvent::RebalanceMove {
            range,
            from,
            to: SILENT,
            phase,
        };
        self.say(OPERATOR, phase(RebalancePhase::Began));
        let change = TraceEvent::RaftChangeAccepted {
            range,
            voters: voters.clone(),
            applied: self.entries,
            term: 1,
        };
        self.say(leader, change);
        let given_up = TraceEvent::RaftChangeGivenUp {
            range,
            voters,
            silent: SILENT,
            term: 1,
        };
        self.say(leader, given_up);
        self.say(OPERATOR, phase(RebalancePhase::Abandoned));
    }

    /// `range` moves a replica to node 4, in the order in which `sim/move.rs` has a move happen:
    /// the operator asks, the leader takes the change and has no route yet, node 4 makes a
    /// placeholder and is given a snapshot, follows the log and has caught up, and the joint
    /// configuration and the last one commit. Then the node that was left asks the leader and
    /// removes its replica. Frames to node 4 are held once, and it is paused once.
    fn moved(&mut self, range: u64) {
        let last = self.entries;
        let [leader, voter, from] = Self::cast(range);
        let mut voters = vec![leader, voter, JOINS];
        voters.sort_unstable();
        let phase = |phase| TraceEvent::RebalanceMove {
            range,
            from,
            to: JOINS,
            phase,
        };
        let node = |id: u64| NodeId::new(u32::try_from(id).expect("small"));
        let state = |server, log_keys| TraceEvent::RaftSnapshotState {
            server,
            range,
            last_index: last,
            last_term: 1,
            applied: last,
            user_keys: 1,
            user_digest: range,
            log_keys,
        };
        let snapshot = |server, taken| TraceEvent::RaftSnapshot {
            server,
            range,
            last_index: last,
            last_term: 1,
            taken,
        };
        self.say(OPERATOR, phase(RebalancePhase::Began));
        let change = TraceEvent::RaftChangeAccepted {
            range,
            voters: voters.clone(),
            applied: last,
            term: 1,
        };
        self.say(leader, change);
        let unrouted = TraceEvent::FrameUnrouted {
            server: leader,
            range,
            to: JOINS,
            answer: false,
        };
        self.say(leader, unrouted);
        self.say(JOINS, TraceEvent::RangeReplicaCreated { range });
        self.say(leader, snapshot(leader, true));
        self.say(leader, state(leader, 3));
        self.committed(range, 1, leader, last + 1);

        let (start, end) = Self::span(range, false);
        let log = KeyPrefix::group(range).span();
        let switch = TraceEvent::SpanInstalled {
            manifest: range,
            spans: vec![(log.start, log.end), (start.clone(), end.clone())],
            seq: range,
            removed: Vec::new(),
            rewritten: Vec::new(),
            added: vec![(range, start.clone(), end.clone())],
            repair: None,
        };
        self.say(JOINS, switch);
        let incarnation = 1_000_000_000 + range * 10 + JOINS;
        let created = TraceEvent::RangeCreated {
            range,
            cause: RangeCause::Snapshot,
            parent: None,
            start: start.clone(),
            end: end.clone(),
            generation: 1,
            voters: NODES.to_vec(),
            floor_index: last,
            floor_term: 1,
            incarnation,
        };
        self.say(JOINS, created);
        self.say(JOINS, snapshot(JOINS, false));
        self.say(JOINS, state(JOINS, 0));
        self.recovered(JOINS, range, incarnation, (last, 1));

        let (from_leader, to_joining) = (node(leader), node(JOINS));
        let (held, released) = (
            TraceEvent::FramesHeld {
                from: from_leader,
                to: to_joining,
                frames: 1,
            },
            TraceEvent::FramesReleased {
                from: from_leader,
                to: to_joining,
                frames: 1,
            },
        );
        self.say(leader, held);
        self.say(leader, released);
        self.say(JOINS, TraceEvent::NodePaused { node: to_joining });
        self.say(JOINS, TraceEvent::NodeResumed { node: to_joining });

        let reset = TraceEvent::RaftProgressReset {
            server: leader,
            range,
            follower: JOINS,
            incarnation,
        };
        self.say(leader, reset);
        let started = TraceEvent::RaftMatchStarted {
            range,
            follower: JOINS,
            incarnation,
            matched: last,
        };
        self.say(leader, started);
        self.append(JOINS, range, last + 1, 1);
        self.applied(JOINS, range, last + 1, Some(key_of(range)));
        let round = TraceEvent::RaftLearnerRound {
            range,
            learner: JOINS,
            from_index: last + 1,
            to_index: last + 1,
            ticks: 2,
            caught_up: true,
        };
        self.say(leader, round);

        let all = [leader, voter, from, JOINS];
        let joint = (NODES.to_vec(), voters.clone(), true);
        for (index, (old, new, joint)) in [
            (last + 2, joint),
            (last + 3, (voters.clone(), Vec::new(), false)),
        ] {
            for server in all {
                self.append(server, range, index, 1);
                let config = TraceEvent::RaftConfig {
                    server,
                    range,
                    index,
                    old: old.clone(),
                    new: new.clone(),
                    joint,
                    learners: Vec::new(),
                };
                self.say(server, config);
            }
            // The leader sends the node that the last configuration leaves out nothing more.
            for server in all.into_iter().filter(|node| joint || *node != from) {
                self.commit(server, range, index, 1);
                if !joint {
                    let descriptor = TraceEvent::RangeDescriptor {
                        range,
                        index,
                        applied: index,
                        start: start.clone(),
                        end: end.clone(),
                        generation: 2,
                        voters: voters.clone(),
                        state: RangeState::Live,
                    };
                    self.say(server, descriptor);
                }
                self.apply(server, range, index, None);
            }
        }
        self.named(self.ranges + range, &[Self::meta(range, 2, false, &voters)]);
        self.say(OPERATOR, phase(RebalancePhase::Done));

        // A run's reads are numbered from the nonce that its start states.
        let seq = self.run_of(from) + range;
        let answered = TraceEvent::RangeCollectionAnswered {
            server: leader,
            range,
            asker: from,
            seq,
            index: last + 3,
            lease: false,
            applied: last + 3,
            generation: Some(2),
            voters,
        };
        self.say(leader, answered);
        let removed = TraceEvent::RangeRemoved {
            range,
            generation: 1,
            incarnation: self.run_of(from) / 10 * 1_000_000_000 + range * 10 + from,
            cause: RangeRemovedCause::Collected,
            kept: Some(RemovalKept {
                seq,
                excluded_at: 2,
                term: 1,
                vote: None,
            }),
        };
        self.say(from, removed);
    }

    /// `server` commits `index` of `range`, an entry of `term`.
    fn commit(&mut self, server: u64, range: u64, index: u64, term: u64) {
        let commit = TraceEvent::RaftCommit {
            server,
            range,
            term,
            index,
        };
        self.say(server, commit);
    }

    /// `server` commits and applies `index` of `range` in term 1.
    fn applied(&mut self, server: u64, range: u64, index: u64, key: Option<Bytes>) {
        self.commit(server, range, index, 1);
        self.apply(server, range, index, key);
    }

    /// `server` applies `index` of `range`, an entry of term 1 that writes `key` or none.
    fn apply(&mut self, server: u64, range: u64, index: u64, key: Option<Bytes>) {
        let effect = key
            .as_ref()
            .map_or(ApplyEffect::None, |_| ApplyEffect::Applied);
        let apply = TraceEvent::RaftApply {
            server,
            range,
            index,
            entry_term: 1,
            hash: range * 1_000_003 + index * 101 + 1,
            key,
            effect,
        };
        self.say(server, apply);
    }

    /// The records. Every replica is made and every range elects a leader, which commits its
    /// entries, one range after the other at each index, and serves a read. One replica of each
    /// range takes a snapshot. The leader appends an entry that nobody else has, another node
    /// wins the next term, and the first one cuts its entry. The new leader splits the range.
    /// Then node 1 crashes and starts again, and node 2 loses its store, starts with nothing and
    /// is given a snapshot of every range.
    pub fn records(mut self) -> Vec<(Option<u64>, TraceEvent)> {
        let last = self.entries;
        let first = self.begun();
        let split: Vec<u64> = first.iter().map(|&range| right_of(range)).collect();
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
