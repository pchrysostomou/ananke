//! The schedules of [`Shape::Back`](super::Shape::Back): X comes back to a node that deleted its
//! replica of it (#346, D-211).
//!
//! **The claim of #346**, in the first four of [`Back`]. X's leader `l` moves a replica from `n` to
//! node 4 while `m` hears nothing of it, and `n` deletes its replica on `l`'s answer. The joint
//! entry of that move is committed. Then `n` is given X again from a state of before the move, and
//! from that moment `m` and `n` hear only each other. They are a majority of the voters from
//! before the move, and neither holds the joint entry.
//!
//! The wire that these need is the driver's. A late copy of a frame is its bytes, sent again from
//! an address of the operator's.
//!
//! **A clock that all but stands still** ([`Back::SlowLeader`]). It stands for a machine that was
//! suspended: when that wakes, its clock has not counted the time. The simulator has no clock that
//! stops and goes on, so node 1's runs at a fiftieth of the rate for the whole run. A leader's
//! guard sees such a clock after two windows and trusts no lease from then on, as it does not see
//! a machine that was steady until it was suspended. So these nodes run without the guard
//! (`LeaseTrustsTheClock`), with D-211's round and without it.
// D-211

use std::collections::BTreeSet;
use std::ops::Range;

use super::*;

/// How X comes back to the asker, in [`Shape::Back`](super::Shape::Back).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Back {
    /// The operator adds it back. The leader has the checkpoint that it took in the move, to feed
    /// node 4, from just below the joint entry.
    TakenInTheMove,
    /// The same, and the leader took the checkpoint before the move.
    TakenBefore,
    /// Nobody adds it back. It was once fed a checkpoint, before it left, and that stream's
    /// frames arrive a second time.
    LateStream,
    /// Nobody adds it back. One append of before it left arrives late. A node without a replica
    /// refuses it, and the leader hears that and streams the checkpoint that it took in the move.
    LateAppend,
    /// Its node restarts between the removal and the return.
    Restarted,
    /// Its node loses its store between them.
    StoreLost,
    /// The range is the right half of X. The node leaves it, and loses its store. X comes back to
    /// the node from a checkpoint of before the split, and X's log splits it again.
    SplitAgain,
    /// The node had stood for X in a term of its own when it left, which the group never reached.
    LaterTerm,
    /// The leader that answers the node has a clock that all but stands still.
    SlowLeader,
    /// A reviewer's probe: the node leaves X twice and comes back twice, and restarts with X and
    /// its mark, with the mark alone, and with both once more.
    Again,
}

/// The node with the slow clock of [`Back::SlowLeader`], and its rate error in parts per million:
/// a fiftieth of the true rate.
pub(super) const SLOW: u64 = 1;
pub(super) const SLOW_DRIFT: i64 = -980_000;

/// How long the two sides of the claim are apart: enough for a few elections.
fn apart() -> Duration {
    election_max() * 6
}

impl Back {
    pub(super) fn name(self) -> &'static str {
        match self {
            Back::TakenInTheMove => "collection-back-taken-in-the-move",
            Back::TakenBefore => "collection-back-taken-before",
            Back::LateStream => "collection-back-late-stream",
            Back::LateAppend => "collection-back-late-append",
            Back::Restarted => "collection-back-restarted",
            Back::StoreLost => "collection-back-store-lost",
            Back::SplitAgain => "collection-back-split-again",
            Back::LaterTerm => "collection-back-later-term",
            Back::SlowLeader => "collection-back-slow-leader",
            Back::Again => "collection-back-again",
        }
    }

    pub(super) fn threshold(self) -> u64 {
        match self {
            Back::TakenInTheMove | Back::LateAppend | Back::LaterTerm => NO_CHECKPOINT,
            _ => THRESHOLD,
        }
    }

    /// Whether the asker loses its store on the way.
    pub(super) fn loses_the_store(self) -> bool {
        matches!(self, Back::StoreLost | Back::SplitAgain | Back::Again)
    }
}

impl Bench {
    /// See [`Back`].
    pub(super) fn back(&mut self, how: Back) -> Result<(), String> {
        match how {
            Back::TakenInTheMove | Back::TakenBefore | Back::LateStream | Back::LateAppend => {
                self.claimed(how)
            }
            Back::Restarted | Back::StoreLost => self.restarted_between(how == Back::StoreLost),
            Back::SplitAgain => self.split_again(),
            Back::LaterTerm => self.later_term(),
            Back::SlowLeader => self.slow_leader(),
            Back::Again => self.again(),
        }
    }

    /// Whether these nodes ask no mark before they make a replica.
    pub(super) fn asks_no_mark(&self) -> bool {
        let below = RangeVariant::ReturnsBelowRemoval;
        self.report.range_variants.contains(below)
    }

    /// `n` is given the range's leader's checkpoint, at `checkpoint` where the shape names it. A
    /// node that asks no mark makes its replica of that. The correct node refuses it, and is
    /// made from the next one that the leader takes.
    pub(super) fn returns(
        &mut self,
        added: usize,
        n: u64,
        checkpoint: Option<u64>,
    ) -> Result<usize, String> {
        let created = if self.asks_no_mark() {
            self.created(added, n, checkpoint)?
        } else {
            let refused = self.outdated(added, n)?;
            self.mark(Mark::Refused, refused);
            self.created(refused, n, None)?
        };
        self.mark(Mark::Created, created);
        Ok(created)
    }

    /// The four forms of the claim.
    fn claimed(&mut self, how: Back) -> Result<(), String> {
        let [l, m, n] = self.bootstrap_drawn();
        self.cast(l, n);
        // `l` has a majority of every range at each cut but the last.
        self.place(l, l)?;
        self.writes(X, &[l, m, n])?;
        let mut late = Vec::new();
        match how {
            Back::TakenBefore => {
                self.checkpoint(l)?;
            }
            Back::LateStream => late = self.fed([l, m, n])?,
            Back::LateAppend => {
                let whole = 0..self.report.records.len();
                late = self.arrived([l, n], whole, |message| {
                    matches!(message, Message::AppendEntries { .. })
                });
                late.truncate(1);
            }
            _ => {}
        }
        self.part(m, &[l, n, JOINER]);
        let moved = self.change(X, &[l, m, JOINER])?;
        self.reaches(&[l, JOINER], X, 2)?;
        let retired = self.collects(moved)?;
        self.mark(Mark::Retired, retired);
        match how {
            Back::TakenInTheMove | Back::TakenBefore => {
                let added = self.change(X, &[l, n, JOINER])?;
                self.mark(Mark::Added, added);
                self.returns(added, n, None)?;
                self.old_voters_alone([l, m, n]);
            }
            Back::LateStream => {
                self.old_voters_alone([l, m, n]);
                self.arrives_late(n, late, retired, None)?;
            }
            _ => {
                self.arrives_late(n, late, retired, None)?;
                self.old_voters_alone([l, m, n]);
            }
        }
        self.run_for(apart());
        let healed = self.now();
        self.mark(Mark::Healed, healed);
        if self.asks_no_mark() {
            return Ok(());
        }
        if matches!(how, Back::TakenInTheMove | Back::TakenBefore) {
            self.serves(&[l, n, JOINER], 3)?;
        } else {
            self.serves(&[l, m, JOINER], 2)?;
        }
        Ok(())
    }

    /// `m` and `n` hear each other and nobody else.
    fn old_voters_alone(&mut self, [l, m, n]: [u64; 3]) {
        self.sim.heal();
        self.part(l, &[m, n]);
        self.part(JOINER, &[m, n]);
        let cut = self.now();
        self.mark(Mark::Cut, cut);
    }

    /// `n` falls behind a checkpoint of `l`'s and is fed it: the frames that did it, the append
    /// that `n` refused before them first.
    fn fed(&mut self, [l, m, n]: [u64; 3]) -> Result<Vec<Bytes>, String> {
        self.part(n, &[l, m]);
        self.takes_another(l)?;
        self.sim.heal();
        let healed = self.now();
        let what = "n takes a checkpoint over its replica";
        let (installed, ()) = self.until(healed, STEP, what, |record| match record.event {
            TraceEvent::RaftSnapshot {
                server,
                range: X,
                taken: false,
                ..
            } if server == n => Some(()),
            _ => None,
        })?;
        let (_, frames) = self.stream([l, n], healed..installed + 1)?;
        self.reaches(&[l, m, n], X, 1)?;
        self.writes(X, &[l, m, n])?;
        Ok(frames)
    }

    /// The checkpoint of X that `to` installed last in this stretch of the trace, by its last
    /// index, and the frames with which `from` fed it: the append that `to` refused first, and the
    /// chunks.
    fn stream(
        &self,
        [from, to]: [u64; 2],
        within: Range<usize>,
    ) -> Result<(u64, Vec<Bytes>), String> {
        let mut last_first = self.report.records[within.clone()].iter().rev();
        let checkpoint = last_first
            .find_map(|record| match record.event {
                TraceEvent::RaftSnapshot {
                    server,
                    range: X,
                    last_index,
                    taken: false,
                    ..
                } if server == to => Some(last_index),
                _ => None,
            })
            .ok_or_else(|| format!("node {to} was fed no checkpoint of X"))?;
        let append = |message: &Message| matches!(message, Message::AppendEntries { .. });
        let chunk = |message: &Message| {
            matches!(message, Message::InstallSnapshot { last_index, .. }
                if *last_index == checkpoint)
        };
        let mut frames = self.arrived([from, to], within.clone(), append);
        frames.truncate(1);
        frames.extend(self.arrived([from, to], within, chunk));
        Ok((checkpoint, frames))
    }

    /// X's leader `l`, which has a checkpoint or none, writes until it takes another and has
    /// compacted its log to it: the new one's last index.
    fn takes_another(&mut self, l: u64) -> Result<u64, String> {
        let from = self.now();
        let past = self.applied(l, X);
        self.puts(usize::try_from(THRESHOLD).expect("small") + 4, 0)?;
        let what = format!("node {l} takes a checkpoint of X past {past}");
        let (_, last) = self.until(from, STEP, &what, |record| match record.event {
            TraceEvent::RaftSnapshot {
                server,
                range: X,
                last_index,
                taken: true,
                ..
            } if server == l && last_index >= past => Some(last_index),
            _ => None,
        })?;
        self.compacted(from, l, last)?;
        Ok(last)
    }

    /// The frames of `from`'s with a message of X like that which reached `to` in this stretch
    /// of the trace, in the order in which they were sent.
    fn arrived(
        &self,
        [from, to]: [u64; 2],
        within: Range<usize>,
        like: impl Fn(&Message) -> bool,
    ) -> Vec<Bytes> {
        let until = within.end;
        let reached = self.report.records[within].iter();
        let reached: BTreeSet<MessageId> = reached
            .filter_map(|record| match record.event {
                TraceEvent::MessageDelivered { id, .. } => Some(id),
                _ => None,
            })
            .collect();
        let records = self.report.records[..until].iter();
        records
            .filter(|record| {
                matches!(record.event, TraceEvent::MessageSent { id, .. } if reached.contains(&id))
            })
            .filter_map(|record| {
                let (payload, messages) = sent_of_x(record, from, to)?;
                messages.iter().any(&like).then(|| payload.clone())
            })
            .collect()
    }

    /// `frames` reach `n` late, and a checkpoint comes of them, at `checkpoint` where the shape
    /// names it. One of before `n`'s removal makes a replica only on a node that asks no mark. The
    /// slow leader's shape names one of the removal's own generation, and every node takes that.
    ///
    /// A node that has just deleted its replica drops the range's frames until the replica's core
    /// is gone too. So the first frame is sent until the node makes its placeholder for it, and
    /// the others follow.
    fn arrives_late(
        &mut self,
        n: u64,
        mut frames: Vec<Bytes>,
        retired: usize,
        checkpoint: Option<u64>,
    ) -> Result<(), String> {
        if frames.is_empty() {
            return Err("no frame of the leader's to send again".to_owned());
        }
        let first = frames.remove(0);
        let of = self.report.range;
        let what = format!("node {n} makes a placeholder of range {of}");
        let deadline = self.sim.now() + STEP;
        let mut copy = 1;
        loop {
            self.relays(copy, n, vec![first.clone()]);
            copy += 1;
            let made = self.until(retired, IN_FLIGHT, &what, |record| match record.event {
                TraceEvent::RangeReplicaCreated { range }
                    if range == of && node_of(record) == Some(n) =>
                {
                    Some(())
                }
                _ => None,
            });
            match made {
                Err(_) if self.sim.now() < deadline => {}
                made => {
                    made?;
                    break;
                }
            }
        }
        self.relays(copy, n, frames);
        if self.asks_no_mark() || checkpoint.is_some() {
            let created = self.created(retired, n, checkpoint)?;
            self.mark(Mark::Created, created);
        } else {
            let refused = self.outdated(retired, n)?;
            self.mark(Mark::Refused, refused);
        }
        Ok(())
    }

    /// Sends `frames` to `n` from the operator's `copy`th address.
    fn relays(&self, copy: u64, n: u64, frames: Vec<Bytes>) {
        let env = self.sim.env(self.operator);
        env.clone().spawn("relay", release(env, copy, n, frames));
    }

    /// See [`Back::Restarted`] and [`Back::StoreLost`].
    fn restarted_between(&mut self, lost: bool) -> Result<(), String> {
        let [l, m, n] = self.bootstrap_drawn();
        self.cast(l, n);
        self.place(l, m)?;
        let checkpoint = self.checkpoint(l)?;
        let dropped = self.change(X, &[l, m])?;
        let retired = self.collects(dropped)?;
        self.mark(Mark::Retired, retired);
        let restarted = self.starts_again(n, lost)?;
        self.mark(Mark::Restarted, restarted);
        let added = self.change(X, &[l, m, n])?;
        self.mark(Mark::Added, added);
        self.returns(added, n, Some(checkpoint))?;
        self.serves(&[l, m, n], 3)?;
        Ok(())
    }

    /// See [`Back::Again`].
    fn again(&mut self) -> Result<(), String> {
        let [l, m, n] = self.bootstrap_drawn();
        self.cast(l, n);
        self.place(l, m)?;
        self.checkpoint(l)?;
        let dropped = self.change(X, &[l, m])?;
        self.collects(dropped)?;
        let added = self.change(X, &[l, m, n])?;
        self.created(added, n, None)?;
        self.serves(&[l, m, n], 3)?;
        // With X, and with the mark of its first removal.
        self.starts_again(n, false)?;
        self.serves(&[l, m, n], 3)?;
        let dropped = self.change(X, &[l, m])?;
        let retired = self.collects(dropped)?;
        self.mark(Mark::Retired, retired);
        // With the mark alone, and on half of the seeds with no store.
        let lost = self.draw.below(2) == 0;
        let restarted = self.starts_again(n, lost)?;
        self.mark(Mark::Restarted, restarted);
        let added = self.change(X, &[l, m, n])?;
        self.mark(Mark::Added, added);
        let created = self.created(added, n, None)?;
        self.mark(Mark::Created, created);
        self.serves(&[l, m, n], 5)?;
        // A voter with a mark beside it loses its store: no start makes the range, and its leader
        // feeds it.
        let lost = self.starts_again(n, true)?;
        self.mark(Mark::Healed, lost);
        self.created(lost, n, None)?;
        self.serves(&[l, m, n], 5)?;
        self.starts_again(n, false)?;
        self.serves(&[l, m, n], 5)?;
        Ok(())
    }

    /// Node `n` crashes, loses its store where `lost` says so, and comes back: the record at
    /// which it states what it holds.
    fn starts_again(&mut self, n: u64, lost: bool) -> Result<usize, String> {
        let from = self.now();
        self.sim.crash(self.node(n));
        self.sim.restart(self.node(n));
        self.start_after(n, lost);
        let what = format!("node {n} states what it holds");
        self.until(from, STEP, &what, |record| {
            (node_of(record) == Some(n)
                && matches!(record.event, TraceEvent::RangesRestated { .. }))
            .then_some(())
        })
        .map(|(at, ())| at)
    }

    /// See [`Back::SplitAgain`].
    fn split_again(&mut self) -> Result<(), String> {
        let [l, m, n] = self.bootstrap_drawn();
        self.cast(l, n);
        self.place(l, m)?;
        // The checkpoint of X that `n` will be fed.
        self.checkpoint(l)?;
        self.leases_ids(l)?;
        let right = self.splits()?;
        self.report.range = right;
        self.reaches(&[l, m, n], right, 2)?;
        self.until_seen(STEP, "the right half has a leader", |seen| {
            [l, m, n]
                .iter()
                .any(|server| Self::settled(seen, *server, right))
        })?;
        self.lead(right, l)?;
        self.writes(right, &[l, m, n])?;
        let dropped = self.change(right, &[l, m])?;
        let retired = self.collects(dropped)?;
        self.mark(Mark::Retired, retired);
        let restarted = self.starts_again(n, true)?;
        self.mark(Mark::Restarted, restarted);
        let what = "n splits X again";
        let (split, ()) = self.until(restarted, STEP, what, |record| match record.event {
            TraceEvent::RangeSplit {
                range: X,
                right: of,
                ..
            } if node_of(record) == Some(n) && of == right => Some(()),
            _ => None,
        })?;
        self.mark(Mark::SplitAgain, split);
        self.run_for(IN_FLIGHT);
        if self.asks_no_mark() {
            return Ok(());
        }
        let added = self.change(right, &[l, m, n])?;
        self.mark(Mark::Added, added);
        let created = self.created(added, n, None)?;
        self.mark(Mark::Created, created);
        // `n` is quarantined, since it lost its store, and never leads. It applies what the two
        // halves write.
        self.reaches(&[l, m, n], right, 4)?;
        self.writes(right, &[l, m, n])?;
        self.writes(X, &[l, m, n])?;
        Ok(())
    }

    /// See [`Back::LaterTerm`].
    fn later_term(&mut self) -> Result<(), String> {
        let [l, m, n] = self.bootstrap_drawn();
        self.cast(l, n);
        self.place(l, m)?;
        self.writes(X, &[l, m, n])?;
        // `n` is told to stand, and nobody hears it.
        let from = self.now();
        let _ = self.ask(X, l, vec![Command::Transfer { to: n }]);
        let (_, term) = self.until(from, STEP, "n stands for X", |record| match record.event {
            TraceEvent::RaftTerm {
                server,
                range: X,
                term,
                role: "candidate",
                ..
            } if server == n => Some(term),
            _ => None,
        })?;
        self.part(n, &[l, m, JOINER]);
        let dropped = self.change(X, &[l, m])?;
        self.reaches(&[l], X, 2)?;
        self.sim.heal();
        let retired = self.collects(dropped)?;
        self.mark(Mark::Retired, retired);
        let added = self.change(X, &[l, m, n])?;
        self.mark(Mark::Added, added);
        let created = self.created(added, n, None)?;
        self.mark(Mark::Created, created);
        let kept = !self
            .report
            .range_variants
            .contains(RangeVariant::ReturnsInTheStreamsTerm);
        if kept {
            // The leader hears of `n`'s term, and its office ends with the change it was
            // driving. The operator asks for the change again.
            let what = "the leader hears of n's term";
            self.until(created, STEP, what, |record| match record.event {
                TraceEvent::RaftTerm {
                    server,
                    range: X,
                    term: of,
                    role: "follower",
                    ..
                } if server == l && of == term => Some(()),
                _ => None,
            })?;
            self.change(X, &[l, m, n])?;
        }
        self.serves(&[l, m, n], 3)?;
        Ok(())
    }

    /// See [`Back::SlowLeader`].
    fn slow_leader(&mut self) -> Result<(), String> {
        let (m, n) = if self.draw.below(2) == 0 {
            (2, 3)
        } else {
            (3, 2)
        };
        self.cast(SLOW, n);
        // `n` leads the meta range, and keeps it with the slow node's word.
        self.place(m, n)?;
        self.writes(X, &[SLOW, m, n])?;
        self.change(X, &[SLOW, m, JOINER])?;
        self.reaches(&[SLOW, m, JOINER], X, 2)?;
        // A leader feeds a server that it has dropped for as long as that answers and there is
        // something new. `n` is to be behind the next checkpoint, so `m` hears its last answer, to
        // the commit of the change, before it writes on.
        self.run_for(IN_FLIGHT * 3);
        // `m` fed node 4 a checkpoint of before the change. It takes one more, of the generation
        // that the slow leader will answer with.
        self.takes_another(m)?;
        self.writes(X, &[SLOW, m, JOINER])?;
        // The slow node leads, and its lease is good for a fraction of a second by its clock.
        self.slow_leads(m)?;
        self.part(SLOW, &[m, JOINER]);
        self.until_seen(STEP, "another leader for X", |seen| {
            Self::settled(seen, m, X) || Self::settled(seen, JOINER, X)
        })?;
        // `m` takes `n` back in place of node 4. The end of that change commits on `n`'s word,
        // `n` never hears that it did, and node 4 never hears of it.
        let added = self.change_by(m, &[SLOW, m, n])?;
        self.mark(Mark::Added, added);
        let (ends, end) = self.plain(added, m, JOINER)?;
        self.block(m, JOINER);
        let what = "n holds the end of the change";
        let (holds, ()) = self.until(ends, STEP, what, |record| {
            config_of(record, n)
                .is_some_and(|(index, ..)| index == end)
                .then_some(())
        })?;
        self.block(m, n);
        // `n` was behind `m`'s checkpoint when `m` took it back, and was fed it.
        let (checkpoint, fed) = self.stream([m, n], added..holds)?;
        let committed = self.commits(holds, m, end)?;
        self.mark(Mark::JointCommitted, committed);
        // Silent for long enough, `n` asks everybody that the meta range names.
        let asked = self.asks(committed, SLOW)?;
        self.mark(Mark::Asked, asked);
        let by_lease = RangeVariant::LeaseAnswersACollector;
        if !self.report.range_variants.contains(by_lease) {
            self.run_for(IN_FLIGHT * 5);
            self.serves(&[SLOW, m, n], 3)?;
            return Ok(());
        }
        let retired = self.collects(asked)?;
        self.mark(Mark::Retired, retired);
        // The frames that fed it arrive a second time.
        self.arrives_late(n, fed, retired, Some(checkpoint))?;
        // `m` is cut off, and node 4 stands with the slow node's vote and `n`'s.
        self.sim.heal();
        self.part(m, &[SLOW, n, JOINER]);
        let cut = self.now();
        self.mark(Mark::Cut, cut);
        let what = "node 4 leads X";
        self.until(cut, STEP * 2, what, |record| match record.event {
            TraceEvent::RaftLeader {
                server: JOINER,
                range: X,
                ..
            } => Some(()),
            _ => None,
        })?;
        self.run_for(IN_FLIGHT);
        Ok(())
    }

    /// The slow node leads X, and `m` and node 4 follow it in its term. One that still stood from
    /// before it took office could take the office from it again.
    fn slow_leads(&mut self, m: u64) -> Result<(), String> {
        let what = format!("node {SLOW} leads X, and nodes {m} and {JOINER} follow it");
        let deadline = self.sim.now() + STEP;
        loop {
            self.lead(X, SLOW)?;
            let followed = self.until_seen(IN_FLIGHT, &what, |seen| {
                seen.leaders.get(&X).is_some_and(|&(term, leader)| {
                    let follows = Some(&(term, "follower"));
                    leader == SLOW
                        && [m, JOINER].map(|server| seen.stands.get(&(server, X)))
                            == [follows, follows]
                })
            });
            match followed {
                Err(_) if self.sim.now() < deadline => {}
                followed => return followed,
            }
        }
    }

    /// X is led by `leader`, which takes on the change to `voters`: the record at which it did.
    /// Another leader's acceptance does not count.
    fn change_by(&mut self, leader: u64, voters: &[u64]) -> Result<usize, String> {
        self.lead(X, leader)?;
        let accepted = self.change(X, voters)?;
        let by = self.leader_of(X)?;
        if by == leader {
            Ok(accepted)
        } else {
            Err(format!(
                "node {by} took the change on, and not node {leader}"
            ))
        }
    }
}
