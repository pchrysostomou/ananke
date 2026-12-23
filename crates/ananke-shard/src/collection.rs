//! Collecting a silent replica requires a read from its range leader (SHARD.md §7, Q27).
//!
//! The collector's reads name the node that asks ([`CollectionRead`]). The leader refuses the
//! descriptor read while its configuration in force names that node, on either side, or its
//! change in flight does (`refusal`), and a change asked of it takes back the reads still
//! waiting there. A descriptor it does answer with is committed state, and where that leaves
//! the node out, nothing after it in the leader's log names the node when it answers. So a
//! descriptor equal to the replica's own is proof as well as one of a later generation
//! (`Candidate::exclusion`).
// D-166

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsStr;
use std::io;
use std::net::SocketAddr;
use std::path::Path;
use std::time::Duration;

use ananke_env::{CollectionRefusal, Environment, File, FileSystem, Instant, OpenOptions, Socket};
use ananke_raft::apply::{Command, Outcome, user_key_of};
use ananke_raft::client::{Reply, Request};
use ananke_raft::types::Term;
use ananke_raft::{Raft, Role, ServerId};
use bytes::Bytes;

use crate::client::{CollectionRead, RangedResponse};
use crate::descriptor::{FIRST_GENERATION, RangeDescriptor};
use crate::range::RangeId;
use crate::round::Cores;
use crate::system::META_RANGE;

/// One local incarnation whose leader has been silent.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Candidate {
    pub(crate) descriptor: RangeDescriptor,
    pub(crate) node: ServerId,
    pub(crate) incarnation: u64,
    pub(crate) last_contact: Instant,
}

/// One clock per local user range, shared by the existing net and Raft tasks.
pub(crate) struct QuietRanges {
    interval: Duration,
    ranges: BTreeMap<RangeId, (Instant, Instant)>,
}

impl QuietRanges {
    pub(crate) fn new(interval: Duration) -> Self {
        Self {
            interval,
            ranges: BTreeMap::new(),
        }
    }

    pub(crate) fn heard(&mut self, range: RangeId, now: Instant) {
        if let Some(clock) = self.ranges.get_mut(&range) {
            *clock = (
                now,
                now.checked_add(self.interval)
                    .unwrap_or(Instant::from_nanos(u64::MAX)),
            );
        }
    }

    pub(crate) fn due(&mut self, cores: &Cores, now: Instant) -> Vec<(RangeId, Instant)> {
        let mut due = Vec::new();
        let next_probe = now
            .checked_add(self.interval)
            .unwrap_or(Instant::from_nanos(u64::MAX));
        for range in cores.ranges().filter(|range| !range.is_system()) {
            let (last, next) = self.ranges.entry(range).or_insert((now, next_probe));
            if cores
                .core(range)
                .is_some_and(|core| core.role() == Role::Leader)
            {
                *last = now;
                *next = next_probe;
            } else if now >= *next {
                due.push((range, *last));
                *next = next_probe;
            }
        }
        due
    }

    pub(crate) fn still_quiet(&self, candidate: &Candidate) -> bool {
        self.ranges
            .get(&candidate.descriptor.range)
            .is_some_and(|&(last, _)| last == candidate.last_contact)
    }

    pub(crate) fn forget(&mut self, range: RangeId) {
        self.ranges.remove(&range);
    }

    /// The one clock of `range`, which last heard a leader at `last_contact`.
    #[cfg(test)]
    pub(crate) fn silent_since(range: RangeId, last_contact: Instant) -> Self {
        let mut quiet = Self::new(Duration::from_secs(2));
        quiet.ranges.insert(range, (last_contact, last_contact));
        quiet
    }
}

/// What the range's leader answered, where it proves that the range dropped the replica
/// (`Candidate::exclusion`): the silent incarnation, and the generation of the descriptor
/// that leaves its node out.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RemovalProof {
    pub(crate) candidate: Candidate,
    pub(crate) excluded_at: u64,
}

/// Why this node refuses `read`, or `None` where the range's core may take it (SHARD.md §7,
/// Q27). A lookup is never refused: it says where the range is and proves nothing.
///
/// **What a leader refuses.** A node its configuration in force names, committed or not and
/// on either side, and a node its change in flight names. A core that does not lead takes
/// the read and refuses it at the step, as it does any other.
///
/// **What an answer is then worth.** A descriptor's voters change only where the plain
/// configuration that ends a joint one applies (`ServerApplier::apply_configuration`), so an
/// answer that leaves the asker out is committed state. A leader appends a configuration
/// only over a committed one (`Raft::on_change`, `Raft::after_commit`), so where the one in
/// force leaves the asker out, no uncommitted one in its log names it. After this check it
/// appends one with nothing asked of it in two places, the joint entry of the change in
/// flight and the `C_new` of the joint entry in force, and the check read whom both name. A
/// change asked of it later takes the read back first (`ServerHost::register_change`). So
/// when the leader answers, nothing after that state in its log names the asker.
///
/// A configuration that an earlier leader left in another log can no longer commit, because
/// a read waits for the first entry of this leader's own term. One that a later leader
/// appends can, and that leader can be there before this one answers: this one may still be
/// applying what it confirmed, or reading by the last of its lease. But the later leader was
/// elected after the asker fell silent, ten timeouts before it asked, and a collector that
/// has heard from it by then deletes nothing ([`QuietRanges::still_quiet`]).
///
/// **What it does not ask** is whether the range is changing (`Raft::changing`). A change
/// stuck on a dead target would then keep the replica of every node the range dropped before
/// it. So a leader answers under a joint configuration that names the asker on neither side,
/// under a `C_new` not yet committed, and while others catch up. A node such a change is
/// dropping gets no proof of it: the answer names that node until `C_new` applies.
// D-166
pub(crate) fn refusal(core: &Raft, read: &CollectionRead) -> Option<CollectionRefusal> {
    let asker = read.proving()?;
    if read.request.client != crate::server::collection_client(asker) {
        return Some(CollectionRefusal::Mismatch);
    }
    if core.role() != Role::Leader {
        return None;
    }
    if core.membership().is_voter(asker) {
        return Some(CollectionRefusal::Named);
    }
    core.change_in_flight()
        .is_some_and(|change| change.new_voters.contains(&asker))
        .then_some(CollectionRefusal::InChange)
}

/// A configured placement describes bootstrap only. After the first removal attempt
/// the local descriptor decides whether the replica exists, just as for a split's
/// right half. The hint lives beside the engine generations so a whole-store refusal
/// cannot restore the old placement. It never asserts that deletion succeeded.
pub(crate) async fn mark_dynamic<E: Environment>(
    env: &E,
    base: &Path,
    range: RangeId,
    kept: Kept,
) -> io::Result<()> {
    let mut name = base
        .file_name()
        .unwrap_or(OsStr::new(".ananke"))
        .to_os_string();
    let vote = kept.vote.map_or("none".to_owned(), |vote| vote.0.to_string());
    name.push(format!(
        "-dynamic-r{}-g{}-t{}-v{vote}",
        range.get(),
        kept.excluded_at,
        kept.term,
    ));
    let parent = inventory_dir(base);
    let marker = parent.join(name);
    let file = env
        .fs()
        .open(&marker, OpenOptions::new().write(true).create(true))
        .await?;
    file.sync().await?;
    env.fs().sync_dir(parent).await
}

/// What a node keeps of a replica it collected: the generation of the answer that allowed it,
/// below which it takes no state of the range again, and the term and the vote the replica
/// had, from which a later replica goes on.
// PROTOTYPE(readd-vote)
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Kept {
    pub(crate) excluded_at: u64,
    pub(crate) term: Term,
    pub(crate) vote: Option<ServerId>,
}

impl Kept {
    /// Both, each number at its largest. Of one term, the vote cast in it.
    fn and(self, other: Self) -> Self {
        let hard = |kept: Self| (kept.term, kept.vote);
        let (term, vote) = if (self.term, self.vote.is_some()) >= (other.term, other.vote.is_some())
        {
            hard(self)
        } else {
            hard(other)
        };
        Self {
            excluded_at: self.excluded_at.max(other.excluded_at),
            term,
            vote,
        }
    }
}

/// What this node kept of each range it was proved to have left. Held in memory by the two
/// tasks that make replicas, and read back from the markers' names at a start.
// PROTOTYPE(readd-vote)
#[derive(Clone, Debug, Default)]
pub(crate) struct Departed(std::sync::Arc<std::sync::Mutex<BTreeMap<RangeId, Kept>>>);

impl Departed {
    pub(crate) fn of(read: impl IntoIterator<Item = (RangeId, Kept)>) -> Self {
        let departed = Self::default();
        for (range, kept) in read {
            departed.raise(range, kept);
        }
        departed
    }

    pub(crate) fn ranges(&self) -> Vec<RangeId> {
        self.held().keys().copied().collect()
    }

    fn held(&self) -> std::sync::MutexGuard<'_, BTreeMap<RangeId, Kept>> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(crate) fn raise(&self, range: RangeId, kept: Kept) {
        let mut held = self.held();
        let at = held.entry(range).or_default();
        *at = at.and(kept);
    }

    /// Whether a state of `range` at `generation` is from before the node's removal.
    pub(crate) fn refuses(&self, range: RangeId, generation: u64) -> bool {
        self.held()
            .get(&range)
            .is_some_and(|kept| generation < kept.excluded_at)
    }

    /// The term and the vote a replica of `range` installed by a leader of `term` starts with:
    /// never less than the replica this node collected had.
    pub(crate) fn hard_state(&self, range: RangeId, term: Term) -> (Term, Option<ServerId>) {
        match self.held().get(&range) {
            Some(kept) if kept.term >= term => (kept.term, kept.vote),
            _ => (term, None),
        }
    }
}

pub(crate) fn inventory_dir(base: &Path) -> &Path {
    let dir = base.parent().unwrap_or(base);
    if dir.as_os_str().is_empty() {
        Path::new(".")
    } else {
        dir
    }
}

pub(crate) fn dynamic_range(base: &Path, name: &OsStr) -> Option<(RangeId, Kept)> {
    let base_name = base.file_name().unwrap_or(OsStr::new(".ananke"));
    let suffix = name
        .as_encoded_bytes()
        .strip_prefix(base_name.as_encoded_bytes())?;
    let text = std::str::from_utf8(suffix.strip_prefix(b"-dynamic-r")?).ok()?;
    let (id, rest) = text.split_once("-g")?;
    let (generation, rest) = rest.split_once("-t")?;
    let (term, vote) = rest.split_once("-v")?;
    let number = |text: &str| {
        let read: u64 = text.parse().ok()?;
        (text == read.to_string()).then_some(read)
    };
    let range = RangeId(number(id)?);
    let kept = Kept {
        excluded_at: number(generation)?,
        term: number(term)?,
        vote: if vote == "none" {
            None
        } else {
            Some(ServerId(number(vote)?))
        },
    };
    (!range.is_system()).then_some((range, kept))
}

impl Candidate {
    /// The proof that the range dropped this replica, where `answer`, the descriptor its
    /// leader confirmed, is one: it is of the replica's range, its voters leave the node out,
    /// and it is of a later generation than the descriptor the replica applied, or that very
    /// descriptor, span, state and voters.
    ///
    /// A later generation meets a replica that missed its removal. An equal descriptor meets
    /// one that has nothing left to hear, and no later generation need ever come: a replica
    /// that applied its own removal, as the leader that drove it does, or a learner whose
    /// change was abandoned after its install. An answer of an earlier generation is behind
    /// what the replica applied and proves nothing, and neither does one of the same
    /// generation that differs in anything.
    ///
    /// Without the leader's refusal ([`refusal`]) neither would do. A learner being added
    /// holds a descriptor that leaves it out from its install until `C_new` applies, and the
    /// leader's own applied descriptor leaves it out for as long.
    // D-166
    fn exclusion(&self, answer: &RangeDescriptor) -> Option<RemovalProof> {
        let own = &self.descriptor;
        (answer.range == own.range
            && !answer.voters.contains(&self.node)
            && (answer.generation > own.generation || answer == own))
            .then(|| RemovalProof {
                candidate: self.clone(),
                excluded_at: answer.generation,
            })
    }
}

struct Query {
    candidate: Candidate,
    range: RangeId,
    targets: BTreeSet<SocketAddr>,
}

/// The request and its permitted responders. All reads share the node socket.
pub(crate) struct Read {
    targets: BTreeSet<SocketAddr>,
    request: CollectionRead,
}

impl Read {
    pub(crate) async fn send<S: Socket>(&self, socket: &S) {
        let bytes = self.request.encode();
        for target in &self.targets {
            let _ = socket.send(*target, bytes.clone()).await;
        }
    }
}

pub(crate) enum Observed {
    Read(Read),
    Proof(RemovalProof),
}

/// At most one outstanding lookup per range. Sequence numbers are unique to
/// this collection client in this run and across its two read stages: the first
/// read of a run carries the number after the run's nonce, and each read the next.
pub(crate) struct Queries {
    client: u64,
    seq: u64,
    active: BTreeMap<RangeId, u64>,
    requests: BTreeMap<u64, Query>,
}

impl Queries {
    pub(crate) fn new(client: u64, run: u64) -> Self {
        Self {
            client,
            seq: run,
            active: BTreeMap::new(),
            requests: BTreeMap::new(),
        }
    }

    fn read(
        &mut self,
        candidate: Candidate,
        range: RangeId,
        targets: BTreeSet<SocketAddr>,
        generation: u64,
        command: Command,
    ) -> Read {
        self.seq = self.seq.wrapping_add(1);
        let asker = candidate.node;
        if let Some(old) = self.active.insert(candidate.descriptor.range, self.seq) {
            self.requests.remove(&old);
        }
        self.requests.insert(
            self.seq,
            Query {
                candidate,
                range,
                targets: targets.clone(),
            },
        );
        Read {
            targets,
            request: CollectionRead {
                range,
                generation,
                asker,
                request: Request {
                    client: self.client,
                    seq: self.seq,
                    command,
                },
            },
        }
    }

    pub(crate) fn begin(
        &mut self,
        candidate: Candidate,
        meta: BTreeSet<SocketAddr>,
    ) -> Option<Read> {
        if candidate.descriptor.range.is_system() || meta.is_empty() {
            return None;
        }
        let key = Bytes::copy_from_slice(user_key_of(&candidate.descriptor.start)?);
        Some(self.read(
            candidate,
            META_RANGE,
            meta,
            FIRST_GENERATION,
            Command::Lookup { key },
        ))
    }

    pub(crate) fn observe(
        &mut self,
        from: SocketAddr,
        answered: RangedResponse,
        mut address: impl FnMut(ServerId) -> Option<SocketAddr>,
    ) -> Option<Observed> {
        let seq = answered.response.seq;
        let query = self.requests.get(&seq)?;
        if answered.response.client != self.client
            || query.range != answered.range
            || !query.targets.contains(&from)
        {
            return None;
        }
        let Reply::Outcome(Outcome::Value(Some(bytes))) = answered.response.reply else {
            return None;
        };
        let descriptor = RangeDescriptor::decode(bytes).ok()?;
        if descriptor.range != query.candidate.descriptor.range {
            return None;
        }
        let query = self.requests.remove(&seq)?;
        self.active.remove(&query.candidate.descriptor.range);
        if query.range != META_RANGE {
            return query.candidate.exclusion(&descriptor).map(Observed::Proof);
        }
        if !descriptor.contains(&query.candidate.descriptor.start) {
            return None;
        }
        let targets: BTreeSet<_> = descriptor
            .voters
            .iter()
            .copied()
            .filter_map(&mut address)
            .collect();
        if targets.is_empty() {
            return None;
        }
        let read = self.read(
            query.candidate,
            descriptor.range,
            targets,
            descriptor.generation,
            Command::DescribeRange,
        );
        Some(Observed::Read(read))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ananke_env::RangeState;
    use ananke_raft::apply::user_key;
    use ananke_raft::client::Response;

    fn candidate() -> Candidate {
        Candidate {
            descriptor: RangeDescriptor {
                range: RangeId(2),
                start: user_key(b"a"),
                end: user_key(b"z"),
                generation: 4,
                voters: vec![ServerId(1), ServerId(2), ServerId(3)],
                state: RangeState::Live,
            },
            node: ServerId(3),
            incarnation: 81,
            last_contact: Instant::ZERO,
        }
    }

    fn reply(read: &Read, descriptor: &RangeDescriptor) -> RangedResponse {
        RangedResponse {
            range: read.request.range,
            response: Response {
                client: read.request.request.client,
                seq: read.request.request.seq,
                reply: Reply::Outcome(Outcome::Value(Some(descriptor.encode()))),
            },
        }
    }

    #[test]
    fn new_leader_contact_or_removing_the_local_slot_expires_an_observed_silence() {
        let local = candidate();
        let range = local.descriptor.range;
        let mut quiet = QuietRanges::new(Duration::from_secs(2));
        quiet.ranges.insert(
            range,
            (local.last_contact, Instant::from_nanos(2_000_000_000)),
        );
        assert!(quiet.still_quiet(&local));
        quiet.heard(RangeId(7), Instant::from_nanos(3_000_000_000));
        assert!(quiet.still_quiet(&local));
        quiet.heard(range, Instant::from_nanos(3_000_000_000));
        assert!(!quiet.still_quiet(&local));
        let next = Candidate {
            last_contact: Instant::from_nanos(3_000_000_000),
            ..local
        };
        assert!(quiet.still_quiet(&next));
        quiet.forget(range);
        assert!(!quiet.still_quiet(&next));
    }

    #[test]
    fn moved_range_names_belong_to_one_engine_and_only_to_user_ranges() {
        let base = Path::new("/data/store");
        assert_eq!(
            dynamic_range(base, OsStr::new("store-dynamic-r2-g7-t5-v3")),
            Some((
                RangeId(2),
                Kept {
                    excluded_at: 7,
                    term: 5,
                    vote: Some(ServerId(3)),
                }
            ))
        );
        assert_eq!(
            dynamic_range(base, OsStr::new("store-dynamic-r2-g7-t5-vnone")),
            Some((
                RangeId(2),
                Kept {
                    excluded_at: 7,
                    term: 5,
                    vote: None,
                }
            ))
        );
        for name in [
            "other-dynamic-r2-g7-t5-v3",
            "store-g1",
            "store-dynamic-r2",
            "store-dynamic-r2-g7",
            "store-dynamic-r2-g7-t5",
            "store-dynamic-r2-g7-t5-v",
            "store-dynamic-r2-g07-t5-v3",
            "store-dynamic-r2-g7-t05-v3",
            "store-dynamic-r2-g7-t5-v3x",
            "store-dynamic-r0-g7-t5-v3",
            "store-dynamic-r1-g7-t5-v3",
            "store-dynamic-r02-g7-t5-v3",
            "store-dynamic-r-2-g7-t5-v3",
            "store-dynamic-r2x-g7-t5-v3",
        ] {
            assert_eq!(dynamic_range(base, OsStr::new(name)), None, "{name}");
        }
        assert_eq!(inventory_dir(base), Path::new("/data"));
        assert_eq!(inventory_dir(Path::new("store")), Path::new("."));
    }

    #[test]
    fn collection_requires_the_current_queries_second_read_from_a_named_voter() {
        let local = candidate();
        let meta: SocketAddr = "127.0.0.1:91".parse().unwrap();
        let voter: SocketAddr = "127.0.0.1:92".parse().unwrap();
        let outsider: SocketAddr = "127.0.0.1:93".parse().unwrap();
        let mut queries = Queries::new(13, 17);
        let begin = |q: &mut Queries| q.begin(local.clone(), BTreeSet::from([meta])).unwrap();
        let first = begin(&mut queries);
        let current = begin(&mut queries);
        assert_eq!(
            [&first, &current].map(|read| read.request.request.seq),
            [18, 19],
            "a run's reads are numbered from its nonce on"
        );
        assert_eq!(current.request.asker, local.node);
        assert_eq!(current.request.proving(), None, "a location proves nothing");
        let mut excluded = local.descriptor.clone();
        excluded.generation += 1;
        excluded.voters = vec![ServerId(1), ServerId(2), ServerId(4)];
        assert!(
            queries
                .observe(meta, reply(&first, &excluded), |_| Some(voter))
                .is_none()
        );
        assert!(
            queries
                .observe(outsider, reply(&current, &excluded), |_| Some(voter))
                .is_none()
        );
        let Some(Observed::Read(confirm)) =
            queries.observe(meta, reply(&current, &excluded), |_| Some(voter))
        else {
            panic!("meta only locates voters")
        };
        assert_eq!(confirm.request.request.command, Command::DescribeRange);
        assert_eq!(confirm.request.proving(), Some(local.node));
        let mut wrong = reply(&confirm, &excluded);
        wrong.range = META_RANGE;
        assert!(queries.observe(voter, wrong, |_| None).is_none());
        assert!(
            queries
                .observe(meta, reply(&confirm, &excluded), |_| None)
                .is_none()
        );
        let mut wrong = reply(&confirm, &excluded);
        wrong.response.client += 1;
        assert!(queries.observe(voter, wrong, |_| None).is_none());
        let Some(Observed::Proof(proof)) =
            queries.observe(voter, reply(&confirm, &excluded), |_| None)
        else {
            panic!("the range leader confirmed removal")
        };
        assert_eq!((proof.candidate, proof.excluded_at), (local, 5));
        assert!(
            queries
                .observe(voter, reply(&confirm, &excluded), |_| None)
                .is_none()
        );
    }

    /// What proves a replica removed (D-166). For a replica whose own descriptor names its
    /// node, which missed its removal: the leader's, of a later generation, without the node.
    /// For one whose own leaves its node out, which has nothing more to hear: that, or its own
    /// descriptor and no other of its generation. An earlier generation, another range's
    /// descriptor and one that names the node prove nothing to either.
    #[test]
    fn a_later_exclusion_or_the_replicas_own_descriptor_in_full_proves_its_removal() {
        let missed = candidate();
        let at = |generation: u64, voters: [u64; 3]| RangeDescriptor {
            generation,
            voters: voters.map(ServerId).to_vec(),
            ..missed.descriptor.clone()
        };
        let applied = Candidate {
            descriptor: at(4, [1, 2, 4]),
            ..missed.clone()
        };
        let proof = |of: &Candidate, excluded_at: u64| {
            Some(RemovalProof {
                candidate: of.clone(),
                excluded_at,
            })
        };

        for replica in [&missed, &applied] {
            assert_eq!(
                replica.exclusion(&at(5, [1, 2, 4])),
                proof(replica, 5),
                "a later generation without the node"
            );
            for (what, answer) in [
                ("a later generation with the node", at(5, [1, 2, 3])),
                ("an earlier generation without it", at(3, [1, 2, 4])),
                (
                    "another range's descriptor",
                    RangeDescriptor {
                        range: RangeId(7),
                        ..at(5, [1, 2, 4])
                    },
                ),
                ("one generation, with the node", at(4, [1, 2, 3])),
                ("one generation, other voters", at(4, [1, 2, 5])),
                (
                    "one generation, another start",
                    RangeDescriptor {
                        start: user_key(b"b"),
                        ..at(4, [1, 2, 4])
                    },
                ),
                (
                    "one generation, another end",
                    RangeDescriptor {
                        end: user_key(b"y"),
                        ..at(4, [1, 2, 4])
                    },
                ),
                (
                    "one generation, another state",
                    RangeDescriptor {
                        state: RangeState::Subsumed,
                        ..at(4, [1, 2, 4])
                    },
                ),
            ] {
                assert_eq!(replica.exclusion(&answer), None, "{what}");
            }
        }
        assert_eq!(
            applied.exclusion(&applied.descriptor),
            proof(&applied, 4),
            "its own descriptor in full"
        );
        assert_eq!(
            missed.exclusion(&applied.descriptor),
            None,
            "the generation it holds, without the node it still names"
        );
    }

    #[test]
    fn a_collector_never_asks_about_a_system_range() {
        let mut system = candidate();
        system.descriptor.range = META_RANGE;
        assert!(
            Queries::new(13, 17)
                .begin(system, BTreeSet::from(["127.0.0.1:91".parse().unwrap()]))
                .is_none()
        );
    }
}
