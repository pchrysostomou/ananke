//! Collecting a silent replica requires a read from its range leader (SHARD.md §7, Q27).

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsStr;
use std::io;
use std::net::SocketAddr;
use std::path::Path;
use std::time::Duration;

use ananke_env::{Environment, File, FileSystem, Instant, OpenOptions, Socket};
use ananke_raft::Role;
use ananke_raft::ServerId;
use ananke_raft::apply::{Command, Outcome, user_key_of};
use ananke_raft::client::{Reply, Request};
use bytes::Bytes;

use crate::client::{RangedRequest, RangedResponse};
use crate::descriptor::{FIRST_GENERATION, RangeDescriptor};
use crate::range::RangeId;
use crate::round::Cores;
use crate::system::{FIRST_USER_RANGE, META_RANGE};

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
        for range in cores.ranges().filter(|r| r.get() >= FIRST_USER_RANGE) {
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
}

/// A descriptor obtained from the leader at a peer location named by meta.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RemovalProof {
    pub(crate) candidate: Candidate,
    pub(crate) excluded_at: u64,
}

/// The snapshot task deletes the same local replica in both arms. Only the
/// fault-injection arm takes a local log entry as authority for the deletion.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Collection {
    /// Q27's higher-generation descriptor read from the range leader.
    Verified(RemovalProof),
    /// D-171's variant acts on an uncommitted configuration in the local log.
    Uncommitted {
        /// The replica's applied descriptor at the time its core was held.
        descriptor: RangeDescriptor,
        /// The store incarnation that observed the append.
        incarnation: u64,
    },
}

impl Collection {
    pub(crate) fn descriptor(&self) -> &RangeDescriptor {
        match self {
            Self::Verified(proof) => &proof.candidate.descriptor,
            Self::Uncommitted { descriptor, .. } => descriptor,
        }
    }
}

/// A configured placement describes bootstrap only. After the first removal attempt
/// the local descriptor decides whether the replica exists, just as for a split's
/// right half. The hint lives beside the engine generations so a whole-store refusal
/// cannot restore the old placement. It never asserts that deletion succeeded.
pub(crate) async fn mark_dynamic<E: Environment>(
    env: &E,
    base: &Path,
    range: RangeId,
) -> io::Result<()> {
    let mut name = base
        .file_name()
        .unwrap_or(OsStr::new(".ananke"))
        .to_os_string();
    name.push(format!("-dynamic-r{}", range.get()));
    let parent = inventory_dir(base);
    let marker = parent.join(name);
    let file = env
        .fs()
        .open(&marker, OpenOptions::new().write(true).create(true))
        .await?;
    file.sync().await?;
    env.fs().sync_dir(parent).await
}

pub(crate) fn inventory_dir(base: &Path) -> &Path {
    let dir = base.parent().unwrap_or(base);
    if dir.as_os_str().is_empty() {
        Path::new(".")
    } else {
        dir
    }
}

pub(crate) fn dynamic_range(base: &Path, name: &OsStr) -> Option<RangeId> {
    let base_name = base.file_name().unwrap_or(OsStr::new(".ananke"));
    let suffix = name
        .as_encoded_bytes()
        .strip_prefix(base_name.as_encoded_bytes())?;
    let id = std::str::from_utf8(suffix.strip_prefix(b"-dynamic-r")?).ok()?;
    let value = id.parse::<u64>().ok()?;
    (value >= FIRST_USER_RANGE && id == value.to_string()).then_some(RangeId(value))
}

impl Candidate {
    fn exclusion(&self, descriptor: RangeDescriptor) -> Option<RemovalProof> {
        (descriptor.range == self.descriptor.range
            && descriptor.generation > self.descriptor.generation
            && !descriptor.voters.contains(&self.node))
        .then(|| RemovalProof {
            candidate: self.clone(),
            excluded_at: descriptor.generation,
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
    request: RangedRequest,
}

impl Read {
    pub(crate) async fn send<S: Socket>(&self, socket: &S) {
        let bytes = self.request.encode_collection_read();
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
/// this collection client in this run and across its two read stages.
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
            request: RangedRequest {
                range,
                generation,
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
        if candidate.descriptor.range.get() < FIRST_USER_RANGE || meta.is_empty() {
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
            return query.candidate.exclusion(descriptor).map(Observed::Proof);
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
            dynamic_range(base, OsStr::new("store-dynamic-r2")),
            Some(RangeId(2))
        );
        for name in [
            "other-dynamic-r2",
            "store-g1",
            "store-dynamic-r0",
            "store-dynamic-r1",
            "store-dynamic-r02",
            "store-dynamic-r-2",
            "store-dynamic-r2x",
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

    #[test]
    fn an_equal_generation_or_a_placement_still_including_the_replica_cannot_retire_it() {
        let local = candidate();
        let mut other = local.descriptor.clone();
        other.generation += 1;
        assert!(local.exclusion(other.clone()).is_none());
        other.voters.retain(|v| *v != local.node);
        other.range = RangeId(7);
        assert!(local.exclusion(other.clone()).is_none());
        other.range = local.descriptor.range;
        other.generation = local.descriptor.generation;
        assert!(local.exclusion(other.clone()).is_none());
        other.generation -= 1;
        assert!(local.exclusion(other).is_none());
        let mut system = local;
        system.descriptor.range = META_RANGE;
        assert!(
            Queries::new(13, 17)
                .begin(system, BTreeSet::from(["127.0.0.1:91".parse().unwrap()]))
                .is_none()
        );
    }
}
