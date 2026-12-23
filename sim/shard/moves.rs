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

/// The leader actually crashed in an incoming learner's round.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CatchupCrash {
    /// The crash time on the simulator clock.
    pub at: Instant,
    /// The group being replaced.
    pub range: u64,
    /// The outgoing voter.
    pub from: u64,
    /// The incoming learner.
    pub to: u64,
    /// The leader that accepted this change.
    pub leader: u64,
    /// The term in which the leader accepted it.
    pub term: u64,
}

impl CatchupCrash {
    /// Verify the actual crash, the leader's accepted change and the incoming
    /// learner's creation before that leader completed its catch-up round.
    ///
    /// # Errors
    ///
    /// The trace lacks the move, accepted change or learner, or the leader
    /// had already lost office or entered the joint configuration.
    pub fn verify(&self, records: &[TraceRecord]) -> Result<(), String> {
        let on_node = |r: &TraceRecord, node| r.node.is_some_and(|id| u64::from(id.get()) == node);
        let crash = records
            .iter()
            .position(|r| match r.event {
                TraceEvent::NodeCrashed { node } => {
                    r.at == self.at && u64::from(node.get()) == self.leader
                }
                _ => false,
            })
            .ok_or_else(|| format!("no crash for {self:?}"))?;
        let before = &records[..crash];
        let began = before
            .iter()
            .rposition(|r| match r.event {
                TraceEvent::RebalanceMove {
                    range,
                    from,
                    to,
                    phase: RebalancePhase::Began,
                } => (range, from, to) == (self.range, self.from, self.to),
                _ => false,
            })
            .ok_or_else(|| format!("no move for {self:?}"))?;
        let attempt = &before[began..];
        let accepted = attempt
            .iter()
            .rposition(|r| match &r.event {
                TraceEvent::RaftChangeAccepted {
                    range,
                    term,
                    voters,
                    ..
                } => {
                    on_node(r, self.leader)
                        && *range == self.range
                        && *term == self.term
                        && voters.contains(&self.to)
                        && !voters.contains(&self.from)
                }
                _ => false,
            })
            .ok_or_else(|| format!("no accepted replacement for {self:?}"))?;
        let round = &attempt[accepted + 1..];
        let incoming = round.iter().any(|r| match r.event {
            TraceEvent::RangeReplicaCreated { range }
            | TraceEvent::RangeCreated {
                range,
                cause: RangeCause::Snapshot,
                ..
            } => on_node(r, self.to) && range == self.range,
            _ => false,
        });
        if !incoming {
            return Err(format!("no incoming learner before {self:?}"));
        }
        let office = before.iter().rev().find_map(|r| match r.event {
            TraceEvent::RaftTerm {
                server,
                range,
                term,
                role,
                ..
            } if server == self.leader && range == self.range => Some((term, role)),
            _ => None,
        });
        let finished = round
            .iter()
            .filter(|r| on_node(r, self.leader))
            .any(|r| match &r.event {
                TraceEvent::RaftConfig {
                    range, joint, old, ..
                } => *range == self.range && (*joint || old.contains(&self.to)),
                TraceEvent::RaftLearnerRound {
                    range,
                    learner,
                    caught_up,
                    ..
                } => *range == self.range && *learner == self.to && *caught_up,
                _ => false,
            });
        if office != Some((self.term, "leader")) || finished {
            return Err(format!(
                "the leader had left the learner round before {self:?}"
            ));
        }
        Ok(())
    }
}

pub(super) struct Target {
    range: u64,
    from: u64,
    to: u64,
    voters: Vec<u64>,
}

type SharedTarget = Arc<Mutex<Option<Target>>>;

pub(super) enum MoveChoice {
    Ordinary,
    Crash(SharedTarget),
    AfterSplit {
        range: u64,
        previous_generation: u64,
        cut: Bytes,
        contact: SocketAddr,
    },
    Return {
        range: u64,
        from: ServerId,
        to: ServerId,
    },
}

impl MoveChoice {
    fn sees_split(&self, descriptor: &RangeDescriptor) -> bool {
        match self {
            Self::AfterSplit {
                range,
                previous_generation,
                cut,
                ..
            } => {
                descriptor.range.get() == *range
                    && descriptor.generation > *previous_generation
                    && descriptor.end == *cut
            }
            _ => true,
        }
    }

    fn voters(&self, initial: &RangeDescriptor, pick: u64) -> Option<(ServerId, ServerId)> {
        if let Self::Return { range, from, to } = self {
            return (initial.range.get() == *range && initial.moved_voters(*from, *to).is_some())
                .then_some((*from, *to));
        }
        let incoming: Vec<_> = (1..=NODES)
            .map(ServerId)
            .filter(|id| !initial.voters.contains(id))
            .collect();
        if initial.voters.is_empty() || incoming.is_empty() {
            return None;
        }
        let from = initial.voters[pick as usize % initial.voters.len()];
        let to = incoming[(pick as usize / initial.voters.len()) % incoming.len()];
        Some((from, to))
    }
}

/// A split is answered only after apply. Read the parent from the answering
/// server or locate it through meta using the preceding client key.
pub(super) fn after_split<E: Environment>(
    env: &E,
    range: u64,
    generation: u64,
    cut: &Bytes,
    contact: SocketAddr,
    stats: &Driver,
) {
    let Some((pick, variants)) = lock(stats).after_split.take() else {
        return;
    };
    let Some(left_key) = (0..KEYS).rev().find(|&i| key(i) < *cut) else {
        return;
    };
    let action = Action {
        at: Duration::ZERO,
        kind: ActionKind::Move,
        range: left_key,
        pick,
        load: Load::Clients,
    };
    let choice = MoveChoice::AfterSplit {
        range,
        previous_generation: generation,
        cut: user_key(cut),
        contact,
    };
    lock(stats).outstanding += 1;
    env.spawn(
        "move split parent",
        run(env.clone(), 242, action, variants, stats.clone(), choice),
    );
}

/// Reverse one confirmed move after its outgoing store has been collected.
/// The trace chooses a candidate. The operator still discovers its placement
/// through meta and verifies that the destination has no initialized replica.
pub(super) struct ReturnTrial {
    pick: Option<u64>,
    cursor: usize,
    replacements: BTreeMap<(u64, u64), u64>,
    empty: BTreeSet<(u64, u64)>,
}

impl ReturnTrial {
    pub(super) fn new(pick: u64) -> Self {
        Self {
            pick: Some(pick),
            cursor: 0,
            replacements: BTreeMap::new(),
            empty: BTreeSet::new(),
        }
    }

    fn observe(&mut self, r: &TraceRecord) {
        let Some(node) = r.node.map(|id| u64::from(id.get())) else {
            return;
        };
        match r.event {
            TraceEvent::RebalanceMove {
                range,
                from,
                to,
                phase: RebalancePhase::Done,
            } => {
                self.replacements.insert((range, from), to);
            }
            TraceEvent::RangeRemoved {
                range,
                cause: ananke_env::RangeRemovedCause::Collected,
                ..
            } => {
                self.empty.insert((range, node));
            }
            TraceEvent::RangeReplicaCreated { range } | TraceEvent::RangeCreated { range, .. } => {
                self.empty.remove(&(range, node));
            }
            _ => {}
        }
    }

    /// True while the admin is waiting for a confirmed move's collection.
    pub(super) fn poll(
        &mut self,
        sim: &Sim,
        admin: NodeId,
        spans: &Spans,
        variants: RangeVariants,
        stats: &Driver,
    ) -> bool {
        let Some(pick) = self.pick else {
            return false;
        };
        if lock(stats).moves_done == 0 {
            return false;
        }
        let fresh = sim.trace_from(self.cursor);
        self.cursor += fresh.len();
        for r in &fresh {
            self.observe(r);
        }
        let candidates: Vec<_> = self
            .empty
            .iter()
            .filter_map(|&(range, to)| {
                let &from = self.replacements.get(&(range, to))?;
                let (_, span) = spans.user().find(|(id, _)| *id == range)?;
                let keys = keys_in(span);
                (span.voters.contains(&from) && !span.voters.contains(&to) && !keys.is_empty())
                    .then(|| (range, from, to, keys[pick as usize % keys.len()]))
            })
            .collect();
        if candidates.is_empty() {
            return true;
        }
        let (range, from, to, key) = candidates[pick as usize % candidates.len()];
        self.pick = None;
        let action = Action {
            at: Duration::ZERO,
            kind: ActionKind::Move,
            range: key,
            pick,
            load: Load::Clients,
        };
        let env = sim.env(admin);
        lock(stats).outstanding += 1;
        env.spawn(
            "return to collected replica",
            run(
                env.clone(),
                241,
                action,
                variants,
                stats.clone(),
                MoveChoice::Return {
                    range,
                    from: ServerId(from),
                    to: ServerId(to),
                },
            ),
        );
        false
    }
}

pub(super) struct DonorCrash {
    target: SharedTarget,
    cursor: usize,
    office: Option<(u64, u64)>,
    learner_seen: bool,
}

impl DonorCrash {
    pub(super) fn start(
        sim: &Sim,
        admin: NodeId,
        key: u64,
        pick: u64,
        variants: RangeVariants,
        stats: &Driver,
    ) -> Self {
        let target = SharedTarget::default();
        let action = Action {
            at: Duration::ZERO,
            kind: ActionKind::Move,
            range: key,
            pick,
            load: Load::Clients,
        };
        let env = sim.env(admin);
        lock(stats).outstanding += 1;
        env.spawn(
            "catch-up move",
            run(
                env.clone(),
                240,
                action,
                variants,
                stats.clone(),
                MoveChoice::Crash(target.clone()),
            ),
        );
        Self {
            target,
            cursor: sim.trace_len(),
            office: None,
            learner_seen: false,
        }
    }

    pub(super) fn poll(&mut self, sim: &Sim) -> Option<CatchupCrash> {
        let target = lock(&self.target);
        let target = target.as_ref()?;
        let fresh = sim.trace_from(self.cursor);
        self.cursor += fresh.len();
        for r in &fresh {
            let node = r.node.map_or(0, |id| u64::from(id.get()));
            match &r.event {
                TraceEvent::RaftChangeAccepted {
                    range,
                    voters,
                    term,
                    ..
                } if *range == target.range && *voters == target.voters => {
                    self.office = Some((node, *term));
                    self.learner_seen = false;
                }
                TraceEvent::RangeReplicaCreated { range }
                | TraceEvent::RangeCreated {
                    range,
                    cause: RangeCause::Snapshot,
                    ..
                } if *range == target.range && node == target.to && self.office.is_some() => {
                    self.learner_seen = true
                }
                TraceEvent::RaftLearnerRound {
                    range,
                    learner,
                    caught_up: true,
                    ..
                } if *range == target.range
                    && *learner == target.to
                    && self.office.is_some_and(|(leader, _)| leader == node) =>
                {
                    self.office = None
                }
                TraceEvent::RaftConfig {
                    range,
                    server,
                    joint,
                    old,
                    ..
                } if *range == target.range
                    && self.office.is_some_and(|(leader, _)| leader == *server)
                    && (*joint || old.contains(&target.to)) =>
                {
                    self.office = None
                }
                TraceEvent::RaftTerm {
                    server,
                    range,
                    term,
                    role,
                    ..
                } if *range == target.range
                    && self.office.is_some_and(|(leader, t)| {
                        *server == leader && (*role != "leader" || *term != t)
                    }) =>
                {
                    self.office = None
                }
                _ => {}
            }
        }
        let (leader, term) = self.office?;
        self.learner_seen.then_some(CatchupCrash {
            at: sim.now(),
            range: target.range,
            from: target.from,
            to: target.to,
            leader,
            term,
        })
    }
}

pub(super) async fn run<E: Environment>(
    env: E,
    n: u64,
    action: Action,
    variants: RangeVariants,
    stats: Driver,
    choice: MoveChoice,
) {
    let result = replace(&env, n, action, variants, &stats, choice).await;
    lock(&stats).outstanding -= 1;
    result.expect("move operator transport or encoding error");
}

async fn replace<E: Environment>(
    env: &E,
    n: u64,
    action: Action,
    variants: RangeVariants,
    stats: &Driver,
    choice: MoveChoice,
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
    // The parent can answer its split before meta has applied the update.
    // Try that server immediately, falling back to meta if it lost office.
    let mut lookups = if matches!(choice, MoveChoice::AfterSplit { .. }) {
        4
    } else {
        1
    };
    let initial = loop {
        let direct = if let MoveChoice::AfterSplit {
            contact,
            range,
            previous_generation,
            ..
        } = &choice
        {
            operator
                .describe_on(*contact, RangeId(*range), *previous_generation)
                .await?
        } else {
            None
        };
        let observed = match direct {
            Some(descriptor) => Some(descriptor),
            None => operator.range_for_key(key(action.range)).await?,
        };
        if let Some(descriptor) = observed
            && choice.sees_split(&descriptor)
        {
            break descriptor;
        }
        lookups -= 1;
        if lookups == 0 {
            return Ok(());
        }
        env.clock().sleep(Duration::from_millis(12)).await;
    };
    let range = initial.range.get();
    if !lock(stats).moving.insert(range) {
        return Ok(());
    }
    let _slot = MoveSlot { stats, range };
    let Some((from, to)) = choice.voters(&initial, action.pick) else {
        return Ok(());
    };
    if to.0 > BOOTSTRAP && !operator.register_node(to, server_addr(to.0)).await? {
        return Ok(());
    }
    // A return is a single operator connection. A lost inventory or root
    // lookup can be asked anew; each call obtains fresh evidence and a new
    // request sequence. Once a change is sent, only its handle is polled.
    let mut retries = if matches!(
        choice,
        MoveChoice::Return { .. } | MoveChoice::AfterSplit { .. }
    ) {
        3
    } else {
        0
    };
    let mut attempt = loop {
        match operator
            .begin(&initial, from, to, Duration::from_secs(2))
            .await?
        {
            MoveStart::Started(attempt) => break attempt,
            MoveStart::Unavailable if retries > 0 => {
                retries -= 1;
                env.clock().sleep(Duration::from_millis(40)).await;
            }
            _ => return Ok(()),
        }
    };
    let mut retry = matches!(choice, MoveChoice::Crash(_));
    if let MoveChoice::Crash(target) = choice {
        *lock(&target) = Some(Target {
            range: initial.range.get(),
            from: from.0,
            to: to.0,
            voters: initial
                .moved_voters(from, to)
                .expect("admitted replacement")
                .into_iter()
                .map(|v| v.0)
                .collect(),
        });
    }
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
                if retry && operator.retry(&mut attempt, Duration::from_secs(2)).await? {
                    retry = false;
                    lock(stats).moves_begun += 1;
                    continue;
                }
                return Ok(());
            }
            other => return Err(io::Error::other(format!("unknown move phase {other:?}"))),
        }
    }
}

struct MoveSlot<'a> {
    stats: &'a Driver,
    range: u64,
}

impl Drop for MoveSlot<'_> {
    fn drop(&mut self) {
        lock(self.stats).moving.remove(&self.range);
    }
}

/// A move as observed from its beginning to its first terminal phase.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MoveWindow {
    /// Moved range.
    pub range: u64,
    /// Outgoing voter.
    pub from: u64,
    /// Incoming voter.
    pub to: u64,
    /// When the operator sent the change.
    pub began: Instant,
    /// Terminal phase and its time, when observed.
    pub terminal: Option<(RebalancePhase, Instant)>,
}

/// A snapshot-created replica whose previous store was collected before
/// a leader accepted a move back to the same (range, node).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReplicaReadd {
    /// Range moved back.
    pub range: u64,
    /// Node receiving the new store.
    pub node: u64,
    /// Incarnation in the collected store's removal record.
    pub retired: u64,
    /// Incarnation in the subsequent snapshot's creation record.
    pub created: u64,
}

impl Report {
    /// Count a return only after removal, a new operator attempt, the leader's
    /// admission and an actual snapshot creation on that same node.
    #[must_use]
    pub fn replica_readds(&self) -> Vec<ReplicaReadd> {
        let mut retired = BTreeMap::new();
        let mut attempts = BTreeMap::new();
        let mut admitted = BTreeSet::new();
        let mut found = Vec::new();
        for r in self.records() {
            let Some(node) = r.node.map(|node| u64::from(node.get())) else {
                continue;
            };
            match &r.event {
                TraceEvent::RangeRemoved {
                    range,
                    incarnation,
                    cause,
                    ..
                } => {
                    let replica = (*range, node);
                    admitted.remove(&replica);
                    attempts.remove(&replica);
                    if *cause == ananke_env::RangeRemovedCause::Collected {
                        retired.insert(replica, *incarnation);
                    } else {
                        retired.remove(&replica);
                    }
                }
                TraceEvent::RebalanceMove {
                    range,
                    from,
                    to,
                    phase: RebalancePhase::Began,
                } if retired.contains_key(&(*range, *to)) => {
                    attempts.insert((*range, *to), *from);
                }
                TraceEvent::RaftChangeAccepted { range, voters, .. } => {
                    for &to in voters {
                        let replica = (*range, to);
                        if attempts
                            .get(&replica)
                            .is_some_and(|from| !voters.contains(from))
                        {
                            admitted.insert(replica);
                        }
                    }
                }
                TraceEvent::RangeCreated {
                    range,
                    cause,
                    incarnation,
                    ..
                } => {
                    let replica = (*range, node);
                    attempts.remove(&replica);
                    let accepted = admitted.remove(&replica);
                    if let Some(old) = retired.remove(&replica)
                        && *cause == RangeCause::Snapshot
                        && accepted
                    {
                        found.push(ReplicaReadd {
                            range: *range,
                            node,
                            retired: old,
                            created: *incarnation,
                        });
                    }
                }
                TraceEvent::RebalanceMove {
                    range,
                    to,
                    phase: RebalancePhase::Abandoned,
                    ..
                } => {
                    attempts.remove(&(*range, *to));
                }
                _ => {}
            }
        }
        found
    }

    /// Pair the move phases. Distinct attempts on one range must not overlap.
    ///
    /// # Errors
    ///
    /// Two outstanding attempts on the same range or an unmatched terminal phase.
    pub fn move_windows(&self) -> Result<Vec<MoveWindow>, String> {
        let mut windows: Vec<MoveWindow> = Vec::new();
        let mut active = BTreeMap::new();
        for r in self.records() {
            let TraceEvent::RebalanceMove {
                range,
                from,
                to,
                phase,
            } = r.event
            else {
                continue;
            };
            if phase == RebalancePhase::Began {
                if active.insert(range, windows.len()).is_some() {
                    return Err(format!("overlapping moves of range {range} at {:?}", r.at));
                }
                windows.push(MoveWindow {
                    range,
                    from,
                    to,
                    began: r.at,
                    terminal: None,
                });
            } else {
                let Some(slot) = active.remove(&range) else {
                    return Err(format!("range {range} traced {phase:?} without a move"));
                };
                let w = &mut windows[slot];
                if (w.from, w.to) != (from, to) {
                    return Err(format!(
                        "range {range} traced {phase:?} for {from}->{to} during {w:?}"
                    ));
                }
                w.terminal = Some((phase, r.at));
            }
        }
        Ok(windows)
    }

    /// Moves that missed their observation bound on a uniformly scheduled
    /// run with a final healthy majority for the moved range.
    ///
    /// # Errors
    ///
    /// A pair of phases that cannot belong to a single move.
    pub fn overdue_moves(&self, bound: Duration) -> Result<Vec<MoveWindow>, String> {
        let windows = self.move_windows()?;
        if !self.checked.uniform() {
            return Ok(Vec::new());
        }
        let live = self.checked.ranges_with_a_majority_up();
        Ok(windows
            .into_iter()
            .filter(|w| {
                let until = w.terminal.map_or(self.checked.ended, |(_, at)| at);
                live.contains(&w.range)
                    && until.duration_since(w.began.max(self.last_fault_healed)) > bound
            })
            .collect())
    }

    /// Require every eligible move to finish or be abandoned within the bound.
    ///
    /// # Errors
    ///
    /// An unmatched phase or the first eligible move that exceeded the bound.
    pub fn moves_finish_by(&self, bound: Duration) -> Result<(), String> {
        if let Some(w) = self.overdue_moves(bound)?.first() {
            let until = w.terminal.map_or(self.checked.ended, |(_, at)| at);
            return Err(format!(
                "seed {}: move bound: range {} {}->{} begun at {:?}, last heal {:?}, terminal {:?}, observed through {until:?}, bound {bound:?}",
                self.seed, w.range, w.from, w.to, w.began, self.last_fault_healed, w.terminal
            ));
        }
        Ok(())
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
