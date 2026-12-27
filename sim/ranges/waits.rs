//! A change that waits for range 0's word on a joining server (SHARD.md §7; D-223, issue #320).
//!
//! Node 4 leads a range and is asked to take on node 6 in node 5's place. Its own file names
//! node 6, so node 6 is fed and catches up without range 0. The joint entry has to carry node
//! 6's address all the same, and the leader takes that from range 0 alone. As soon as node 4
//! has accepted the change, two of range 0's three voters crash. So nobody leads range 0, and
//! the change waits.
//!
//! These runs show both ends of the wait: range 0 has a leader again and answers
//! ([`End::Answered`]), or node 4 hands the lead over before that ([`End::LeadMoved`]).
//!
//! The files of nodes 4 to 6 name all six nodes, and those of the bootstrap nodes name the
//! bootstrap nodes alone. No message is lost at random, as in [`super::placeholder`].
// D-223

use std::collections::BTreeSet;
use std::ops::Range;
use std::time::Duration;

use ananke_env::TraceEvent;
use ananke_env::sim::TraceRecord;
use ananke_raft::ServerId;
use ananke_raft::apply::{Command, Outcome};
use ananke_raft::client::Reply;
use ananke_raft::message::Message;
use ananke_raft::types::Payload;
use ananke_shard::client::RangedResponse;
use ananke_shard::range_variant::RangeVariants;
use bytes::Bytes;

use super::placeholder::{HOLDER, LEADER, PLACED, Run, asks_for, on, sound};
use super::{FIRST_RANGE, NODES, ROOT_RANGE};
use crate::raft::{self, messages_of, server_addr};

/// The range that changes.
const RANGE: u64 = FIRST_RANGE;
/// The node that the change takes on.
const JOINER: u64 = 6;
/// How often the run looks whether the change was accepted. A message takes longer, so no
/// bootstrap node has heard of the change when two of them crash.
const AT_ONCE: Duration = Duration::from_micros(500);
/// How long range 0 has no leader once node 6 has caught up. The question goes out again every
/// 100 ms.
const SILENCE: Duration = Duration::from_secs(2);
/// How long the nodes have to show that nothing more comes.
const SETTLES: Duration = Duration::from_secs(1);
/// How long range 0 has to change its leader, and how often it is asked to.
const TRANSFER: Duration = Duration::from_millis(100);
const TRANSFERS: u64 = 40;

/// What ends the wait.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum End {
    /// Range 0 has a leader again, which answers node 4.
    Answered,
    /// Node 4 hands the lead to node 5 while range 0 has no leader. The change is asked again
    /// a second after range 0 has one.
    LeadMoved,
}

/// One run: a change that waits for range 0's word.
#[derive(Clone, Debug)]
pub struct Waited {
    /// The seed.
    pub seed: u64,
    /// The run's trace.
    pub records: Vec<TraceRecord>,
    /// The bootstrap node that votes in the range and stays up.
    stay: u64,
    /// The voters that the change asks for.
    wanted: [u64; 3],
    /// Where range 0 has lost two of its voters. Node 4 has just accepted the change.
    silent: usize,
    /// Where the range has answered a write in the silence, under node 5 where the lead moved.
    written: usize,
    /// Where the two voters of range 0 start again.
    back: usize,
    /// Where the change is asked again, if it is.
    again: Option<usize>,
}

/// What a run came to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Waits {
    /// How often node 4 asked range 0 about node 6 while range 0 had no leader.
    pub asked: usize,
    /// From range 0's answer to the joint entry.
    pub joint_after: Duration,
    /// Whether node 6 gave up its replica before the change was asked again.
    pub collected: bool,
}

/// A change that waits while range 0 has no leader, until `end`, every node under `variants`,
/// for `seed`.
///
/// # Errors
///
/// What of this did not come about, with the seed.
pub fn waited(seed: u64, end: End, variants: RangeVariants) -> Result<Waited, String> {
    let mut run = Run::of(seed, JOINER, |config| {
        config.range_variants = variants;
        if config.id.0 > NODES {
            let all = (1..=JOINER).map(|id| (ServerId(id), server_addr(id)));
            config.servers = all.collect();
        }
    })?;
    let stay = raft::leader_of_range(&run.cluster.sim, RANGE);
    let wanted = [stay, LEADER, JOINER];
    run.place(RANGE, stay, LEADER)?;
    has_another_root_leader(&mut run, stay)?;

    // A change waits for an entry of its leader's own term, as `Run::change` says.
    run.write(RANGE, 1)?;
    let asked = run.sim().trace_len();
    let change = Command::Change {
        voters: wanted.to_vec(),
    };
    let _ = run.cluster.send_at(RANGE, change, server_addr(LEADER));
    run.until_by(AT_ONCE, asked, "the change was not accepted", |record| {
        matches!(
            record.event,
            TraceEvent::RaftChangeAccepted { range: RANGE, .. }
        )
    })?;
    run.root_outage(stay);
    let silent = run.sim().trace_len();
    run.until(silent, "node 6 did not catch up", caught_up)?;
    run.sim().run_for(SILENCE / 2);
    if end == End::LeadMoved {
        run.lead(RANGE, HOLDER, [stay, LEADER, HOLDER])?;
    }
    run.write(RANGE, 1)?;
    let written = run.sim().trace_len();
    run.sim().run_for(SILENCE / 2);

    let back = run.sim().trace_len();
    for id in (1..=NODES).filter(|id| *id != stay) {
        run.restart(id, false, |_| {});
    }
    let mut again = None;
    match end {
        End::Answered => {
            run.until(silent, "the change did not end", |record| {
                on(record, LEADER) && is_on(record, wanted)
            })?;
        }
        End::LeadMoved => {
            run.until(back, "range 0 elected no leader", leads_range_0)?;
            run.sim().run_for(SETTLES);
            again = Some(run.sim().trace_len());
            run.change(RANGE, wanted)?;
        }
    }
    run.sim().run_for(SETTLES);
    Ok(Waited {
        seed,
        records: run.sim().trace(),
        stay,
        wanted,
        silent,
        written,
        back,
        again,
    })
}

/// Has another node than `stay` lead range 0, so that its leader is one of the two that crash.
/// A leader that stayed up could answer by its lease for a moment. Range 0 holds no key that
/// [`Run::lead`] could write.
fn has_another_root_leader(run: &mut Run, stay: u64) -> Result<(), String> {
    for _ in 0..TRANSFERS {
        if raft::leader_of_range(&run.cluster.sim, ROOT_RANGE) != stay {
            return Ok(());
        }
        let transfer = Command::Transfer {
            to: stay % NODES + 1,
        };
        let _ = run.cluster.send_at(ROOT_RANGE, transfer, server_addr(stay));
        run.sim().run_for(TRANSFER);
    }
    run.not_built(format!("server {stay} leads range 0"))
}

/// Whether `record` ends a round of node 6 in which it caught up.
fn caught_up(record: &TraceRecord) -> bool {
    matches!(
        record.event,
        TraceEvent::RaftLearnerRound {
            range: RANGE,
            learner: JOINER,
            caught_up: true,
            ..
        }
    )
}

/// Whether `record` is range 0's election of a leader.
fn leads_range_0(record: &TraceRecord) -> bool {
    matches!(
        record.event,
        TraceEvent::RaftLeader {
            range: ROOT_RANGE,
            ..
        }
    )
}

/// Whether `record` has a server come to `voters` alone in the range.
fn is_on(record: &TraceRecord, voters: [u64; 3]) -> bool {
    matches!(&record.event, TraceEvent::RaftConfig { range: RANGE, old, joint: false, .. }
        if same(old, voters))
}

fn same(servers: &[u64], voters: [u64; 3]) -> bool {
    servers.iter().copied().collect::<BTreeSet<_>>() == BTreeSet::from(voters)
}

/// Whether `payload` is range 0's answer that says where node 6 is.
fn says_where(payload: &Bytes) -> bool {
    RangedResponse::decode(payload.clone()).is_ok_and(|answer| {
        answer.range.get() == ROOT_RANGE
            && matches!(answer.response.reply, Reply::Outcome(Outcome::Value(Some(ref address)))
                if *address == server_addr(JOINER).to_string())
    })
}

impl Waited {
    /// The correct nodes' verdict. While range 0 has no leader, node 6 catches up, the range
    /// takes a write, node 4 asks again and again, and no joint entry goes out. Then the wait
    /// ends as the run's [`End`] says:
    ///
    /// - Range 0 answers. Node 6 runs one round more, over the write of the wait, and the
    ///   change ends.
    /// - Node 5 leads. Nobody asks any more and no joint entry comes, also once range 0 has a
    ///   leader. Asked again of node 5, the change ends.
    ///
    /// Either way the joint entry and `C_new` carry the address of node 6.
    ///
    /// # Errors
    ///
    /// The first clause that does not hold, with the seed.
    pub fn check(&self) -> Result<Waits, String> {
        let asked = self.waits()?;
        let joint_after = match self.again {
            None => self.ends(LEADER, self.back)?,
            Some(again) => {
                self.gave_up(again)?;
                self.ends(HOLDER, again)?
            }
        };
        sound(self.seed, &self.records, PLACED + 1)?;
        let until = self.again.unwrap_or(self.back);
        let left = |record: &TraceRecord| {
            on(record, JOINER)
                && matches!(record.event, TraceEvent::RangeRemoved { range: RANGE, .. })
        };
        Ok(Waits {
            asked,
            joint_after,
            collected: self.first(self.silent..until, left).is_some(),
        })
    }

    /// The verdict on `LeaderTrustsItsFile`'s run, `Ok` where it is caught: node 4 asks nobody,
    /// and its joint entry and `C_new` go out while range 0 has no leader, both without the
    /// address of node 6. The words of the clause that fails.
    ///
    /// # Errors
    ///
    /// What else the run did, with the seed.
    pub fn caught(&self) -> Result<String, String> {
        let silence = self.silent..self.back;
        let asked = self.asked(LEADER, silence.clone());
        let entries = self.entries(LEADER, silence);
        match self.waits() {
            Err(why)
                if why.contains("the joint entry went out")
                    && asked == 0
                    && entries == BTreeSet::from([(true, false), (false, false)]) =>
            {
                Ok(why)
            }
            other => self.fails(format!(
                "{other:?}, with {asked} questions and the entries (joint, address) {entries:?}"
            )),
        }
    }

    fn fails<T>(&self, why: impl std::fmt::Display) -> Result<T, String> {
        Err(format!("seed {}: {why}", self.seed))
    }

    /// The wait, while range 0 has no leader. How often node 4 asked.
    fn waits(&self) -> Result<usize, String> {
        let silence = self.silent..self.back;
        if self.first(silence.clone(), leads_range_0).is_some() {
            return self.fails("range 0 elected a leader with one voter up");
        }
        if self.joint(silence.clone()).is_some() {
            return self.fails("the joint entry went out while range 0 had no leader");
        }
        if self.first(self.silent..self.written, caught_up).is_none() {
            return self.fails("node 6 had not caught up, so the change waited for more");
        }
        match self.asked(LEADER, silence) {
            asked @ 0..2 => self.fails(format!("node 4 asked range 0 {asked} times and waited")),
            asked => Ok(asked),
        }
    }

    /// The change went with node 4's office: node 5 leads, and from the write that it answered
    /// until `again` nobody asks about node 6 and no joint entry comes.
    fn gave_up(&self, again: usize) -> Result<(), String> {
        let took_over = |record: &TraceRecord| {
            matches!(
                record.event,
                TraceEvent::RaftLeader {
                    server: HOLDER,
                    range: RANGE,
                    ..
                }
            )
        };
        if self.first(self.silent..self.written, took_over).is_none() {
            return self.fails("node 5 did not take over");
        }
        for by in [LEADER, HOLDER] {
            let asked = self.asked(by, self.written..again);
            if asked > 0 {
                return self.fails(format!(
                    "node {by} asked range 0 about node 6 {asked} times after the lead had moved"
                ));
            }
        }
        if self.joint(self.silent..again).is_some() {
            return self.fails("the joint entry went out although the lead had moved");
        }
        Ok(())
    }

    /// How the change ends under `leader`, from `from` on: it asks, range 0 answers, node 6
    /// ends a round after the answer that covers all that `leader` had applied before, the
    /// joint entry and `C_new` carry the address, and each new voter has `C_new`. From the
    /// answer to the joint entry.
    fn ends(&self, leader: u64, from: usize) -> Result<Duration, String> {
        let end = self.records.len();
        let answers = |record: &TraceRecord| {
            matches!(&record.event, TraceEvent::MessageSent { to, payload, .. }
                if *to == server_addr(leader) && says_where(payload.bytes()))
        };
        let Some(answer) = self.first(from..end, answers) else {
            return self.fails(format!(
                "range 0 did not tell node {leader} where node 6 is"
            ));
        };
        if self.asked(leader, from..answer) == 0 {
            return self.fails("range 0 answered a question from before its outage's end");
        }
        let Some(joint) = self.joint(from..end) else {
            return self.fails("no joint entry came after range 0's answer");
        };
        if joint < answer {
            return self.fails("the joint entry came before range 0's answer");
        }
        let behind = self.applied(leader, from);
        let covers = |record: &TraceRecord| {
            caught_up(record)
                && matches!(record.event, TraceEvent::RaftLearnerRound { to_index, .. }
                    if Some(to_index) >= behind)
        };
        if self.first(answer..joint, covers).is_none() {
            return self.fails(format!(
                "node 6 ran no round to entry {behind:?} between range 0's answer and the joint \
                 entry"
            ));
        }
        let entries = self.entries(leader, from..end);
        if entries != BTreeSet::from([(true, true), (false, true)]) {
            return self.fails(format!(
                "the entries that name node 6 are, as (joint, address), {entries:?}"
            ));
        }
        for server in self.wanted {
            let mut of_the_range = self.records.iter().rev().filter(|record| {
                on(record, server)
                    && matches!(record.event, TraceEvent::RaftConfig { range: RANGE, .. })
            });
            if !of_the_range
                .next()
                .is_some_and(|last| is_on(last, self.wanted))
            {
                return self.fails(format!("node {server} is not on the new voters at the end"));
            }
        }
        Ok(self.records[joint]
            .at
            .duration_since(self.records[answer].at))
    }

    /// Where the first record of `part` is that satisfies `seen`.
    fn first(&self, part: Range<usize>, seen: impl Fn(&TraceRecord) -> bool) -> Option<usize> {
        let at = self.records[part.clone()].iter().position(seen)?;
        Some(part.start + at)
    }

    /// Where a server first has the change's joint entry in `part`.
    fn joint(&self, part: Range<usize>) -> Option<usize> {
        self.first(part, |record| {
            matches!(&record.event, TraceEvent::RaftConfig { range: RANGE, new, joint: true, .. }
                if same(new, self.wanted))
        })
    }

    /// How often node `by` asked range 0 about node 6 in `part`. A question goes to every voter
    /// of range 0, so those to the voter that stays up are counted.
    fn asked(&self, by: u64, part: Range<usize>) -> usize {
        let asks = |record: &&TraceRecord| {
            matches!(&record.event, TraceEvent::MessageSent { from, to, payload, .. }
                if (*from, *to) == (server_addr(by), server_addr(self.stay))
                    && asks_for(payload.bytes(), JOINER))
        };
        self.records[part].iter().filter(asks).count()
    }

    /// The configuration entries that node `by` sent in `part` and that name node 6 a voter:
    /// whether each is joint, and whether it carries node 6's address.
    fn entries(&self, by: u64, part: Range<usize>) -> BTreeSet<(bool, bool)> {
        let mut found = BTreeSet::new();
        for record in &self.records[part] {
            let TraceEvent::MessageSent { from, payload, .. } = &record.event else {
                continue;
            };
            if *from != server_addr(by) {
                continue;
            }
            for (range, message) in messages_of(payload) {
                let Message::AppendEntries { entries, .. } = message else {
                    continue;
                };
                for entry in entries {
                    let Payload::Config(config) = entry.payload else {
                        continue;
                    };
                    let joins = ServerId(JOINER);
                    let new = config.new_voters.iter().flatten();
                    if range == RANGE && config.voters.iter().chain(new).any(|id| *id == joins) {
                        let address = config.addresses.get(&joins);
                        let carries = address
                            .is_some_and(|address| *address == server_addr(JOINER).to_string());
                        found.insert((config.new_voters.is_some(), carries));
                    }
                }
            }
        }
        found
    }

    /// The last entry of the range that `server` had applied by `to`.
    fn applied(&self, server: u64, to: usize) -> Option<u64> {
        let applied = self.records[..to]
            .iter()
            .filter_map(|record| match record.event {
                TraceEvent::RaftApply {
                    server: by,
                    range: RANGE,
                    index,
                    ..
                } if by == server => Some(index),
                _ => None,
            });
        applied.max()
    }
}
