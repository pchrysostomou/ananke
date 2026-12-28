//! The write bound where only a server with a slow clock can win a range (SHARD.md §8).
//!
//! After the last heal each range has to complete a write within [`LIVENESS_TIMEOUTS`] maximum
//! election timeouts: 2 s. A server counts its election timeout by its own clock, and on a
//! quarter of the seeds one server's clock runs at a quarter to a third of the true rate
//! (`draw_clocks`). Where the others are refused, or have a shorter log than the voters they
//! need, that server alone can win. Then 2 s of true time are worth three of its timeouts and
//! not ten, and two lost messages failed a correct run (issue #401).
//!
//! So the bound is read by the clock that the range needs. At each moment the time counts by
//! the fastest clock among the servers that could win the range just then, with the voters that
//! hold a replica of it. A voter without one may give its vote (D-251), but it acknowledges
//! nothing, so it is not counted here. Where one of these servers has no slow clock that is true
//! time, and the bound is the 2 s that it always was. Where all of them have one, ten of their
//! timeouts are up to 8 s.
//!
//! A right half can lack nothing but replicas. A node makes its own when it applies the split, and
//! the log of the range that was split has to reach it first. So the time counts by the servers
//! that can win that range, by the same rule. Where nobody can win for another reason, true time
//! counts.
//!
//! A range that was merged into the one on its left has ended, and that one holds its keys. So the servers
//! that count are that one's, whatever servers the ended range had, or the range that it was split from.
//!
//! The end of a freeze for a merge has a bound of its own (`Owed::Thaw`), and it waits for a leader and
//! not for an election. While the attempt is open the left range's leader alone can end it, and that one
//! gives it up when it has waited by its own clock. After that the frozen range's leader asks what became
//! of it, when it has waited by its own. So the time counts by the clock of the leader that has to act,
//! where that is slow, though a faster server could win. Where nobody leads that range, it counts as for a
//! write. Before the attempt began nobody waited for anything, and true time counts.
//!
//! A left range that lost the data of a majority of its replicas has no leader, and then nobody can end an
//! open attempt. While that is so nothing counts, and the time begins anew when it has its majority again.
//!
//! Nobody can take a write to a frozen key, whoever could win its range. So while the freeze lasts no
//! time counts for that write: it is owed two seconds after the thaw, and until then the freeze has its own
//! bound. A write that any of several keys could have brought waits so only while each key that a client
//! has asked for is frozen. And where nobody can end the freeze, nobody is asked for that write.
//!
//! A run that ends 2.2 s after the heal cannot say what happens at 5 s. So the driver goes on
//! (`go_on`) while something that is owed has time left, where a clock is slow or a freeze outlasts the
//! last heal. That asks the same question later. It is no excuse: a range that has no write when its time
//! is over fails as before.
// D-268, D-280

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use ananke_env::sim::{Sim, Trace, TraceRecord};
use ananke_env::{Instant, TraceEvent};
use ananke_raft::core::{Variant, Variants};
use bytes::Bytes;
use moirae_sched::Policy;

use super::{
    ClientStats, Electorate, LIVENESS_TIMEOUTS, Logs, Report, Run, Unheld, election_max, end_of,
    range_of, says_who_votes,
};
use crate::lin::History;
use crate::shard::merges::{Attempted, attempts_of};

/// From how many parts per million behind true time a clock is slow. `draw_clocks` draws a
/// server at 650,000 to 750,000, or at 100,000 at most. At 100,000 the 2 s are still nine
/// timeouts, so the bound stays true time there.
pub const SLOW_CLOCK_PPM: i64 = 500_000;

/// Whether a clock whose rate is wrong by `ppm` parts per million is slow.
#[must_use]
pub fn is_slow(ppm: i64) -> bool {
    ppm <= -SLOW_CLOCK_PPM
}

/// What is owed after the last heal.
// D-280: the end of a freeze, and the keys of a write.
#[derive(Clone, Debug)]
pub(crate) enum Owed {
    /// A completed write, within [`LIVENESS_TIMEOUTS`] maximum election timeouts, by the clock of a
    /// server that can win one of the ranges `of`. While each of `keys` that was asked for is frozen nothing
    /// counts, and the time begins at the thaw.
    Write {
        /// The ranges of which any one could have been in time.
        of: BTreeSet<u64>,
        /// The keys of which any one could have been written, each from when on it was asked for.
        keys: BTreeMap<Bytes, Instant>,
    },
    /// The end of the freeze for one attempt at a merge, `within` of `healed`, by the clock of the leader
    /// that has to act ([`Attempted::waits_for`]).
    Thaw {
        /// The attempt.
        one: Attempted,
        /// When the last fault healed.
        healed: Instant,
        /// The time by that clock.
        within: Duration,
    },
}

/// Whom something that is owed waits for at a moment.
enum Awaited {
    /// The leader of this range, who has to end a freeze.
    Leader(u64),
    /// A server that can win one of the ranges that owe a write. The end of a freeze has none.
    Winner,
}

/// What a reading of the time after the last heal finds against a run.
pub(crate) struct Late {
    /// What is owed.
    pub(crate) owed: Owed,
    /// What the check says.
    pub(crate) why: String,
}

/// The verdict of a reading that found `late`: the first of it.
pub(crate) fn first_of(late: Vec<Late>) -> Result<(), String> {
    late.into_iter().next().map_or(Ok(()), |late| Err(late.why))
}

/// Whether a step of `Report::splits_taken` is a merge and no split. A merge takes every key of the
/// range that ends, so it names no first one.
// D-280
pub(super) fn is_merge(first: &Bytes) -> bool {
    first.is_empty()
}

/// `range` and every range that `splits` cut from it, in the order in which they were taken. A range that
/// was merged into another has ended, and that other one stands in its place.
pub(super) fn cut_from(splits: &[(u64, u64, Bytes, Instant)], range: u64) -> BTreeSet<u64> {
    let mut cut = BTreeSet::from([range]);
    for (parent, right, first, _) in splits {
        if cut.contains(parent) {
            if is_merge(first) {
                cut.remove(parent);
            }
            cut.insert(*right);
        }
    }
    cut
}

/// `range`, the range that it was split from, the one that this was split from, and so on. A merge gives
/// a range no replica, so what it took in is not in the line.
fn line_of(splits: &[(u64, u64, Bytes, Instant)], range: u64) -> Vec<u64> {
    let mut line = vec![range];
    for (parent, right, first, _) in splits.iter().rev() {
        if line.last() == Some(right) && !is_merge(first) {
            line.push(*parent);
        }
    }
    line
}

/// What a moment of a run says of who can win its ranges.
struct Moment {
    /// The majority rule's answer with the voters that hold a replica.
    held: BTreeMap<u64, Electorate>,
    /// The same with those that hold none beside them.
    with_unheld: BTreeMap<u64, Electorate>,
    /// The logs of the ranges that are asked about.
    logs: Logs,
    /// The term and the server of each range's leader.
    leaders: BTreeMap<u64, (u64, u64)>,
}

impl Moment {
    /// The moment after `records`, for questions about `ranges`.
    fn after(records: &[TraceRecord], ranges: &BTreeSet<u64>) -> Self {
        let mut moment = Self {
            held: Report::electorates_in(records, Unheld::DoesNot),
            with_unheld: Report::electorates_in(records, Unheld::Counts),
            logs: Logs::new(),
            leaders: BTreeMap::new(),
        };
        moment.follow(records, ranges);
        moment
    }

    /// Whether `range` has a majority up, as [`Report::ranges_with_a_majority_up`] reads it.
    // D-280
    fn has_a_majority(&self, range: u64) -> bool {
        (self.with_unheld.get(&range)).is_some_and(|electorate| electorate.live)
    }

    /// Takes in `records`, which say nothing of who can vote. A leader is the last to be elected, until
    /// it steps down or its node crashes.
    fn follow(&mut self, records: &[TraceRecord], ranges: &BTreeSet<u64>) {
        Report::follow_logs(&mut self.logs, records, ranges);
        for record in records {
            match &record.event {
                TraceEvent::RaftLeader {
                    server,
                    range,
                    term,
                    ..
                } => {
                    let last = self.leaders.entry(*range).or_default();
                    *last = (*last).max((*term, *server));
                }
                TraceEvent::RaftTerm {
                    server,
                    range,
                    role,
                    ..
                } if *role != "leader" => {
                    (self.leaders).retain(|of, (_, leader)| (*of, *leader) != (*range, *server));
                }
                TraceEvent::NodeCrashed { node } => {
                    let node = u64::from(node.get());
                    self.leaders.retain(|_, (_, leader)| *leader != node);
                }
                _ => {}
            }
        }
    }

    /// The server by whose clock the time counts in which a range's leader has to act, and where nobody
    /// leads it the servers of [`Moment::servers_for_a_write`]. `line` is that range and those that it
    /// came from ([`line_of`]).
    // D-280
    fn servers_for_a_thaw(&self, line: &[u64]) -> BTreeSet<u64> {
        let leader = line.first().and_then(|range| self.leaders.get(range));
        leader.map_or_else(
            || self.servers_for_a_write(line),
            |(_, server)| BTreeSet::from([*server]),
        )
    }

    /// The servers that can bring a range to complete a write. `line` is that range and those that
    /// it came from ([`line_of`]).
    ///
    /// They are the ones that can win it with the voters that hold a replica. Where there is none,
    /// and with the other voters there would be, the range waits for a replica. That one comes when
    /// its node applies the split in the range before it in the line, so the same is asked of that
    /// one.
    fn servers_for_a_write(&self, line: &[u64]) -> BTreeSet<u64> {
        for range in line {
            let winners = |electorates: &BTreeMap<u64, Electorate>| {
                let end = |server: u64| {
                    let log = self.logs.get(&(*range, server));
                    log.and_then(end_of).unwrap_or_default()
                };
                let electorate = electorates.get(range);
                electorate.map(|it| it.winners(end)).unwrap_or_default()
            };
            let able = winners(&self.held);
            if !able.is_empty() || winners(&self.with_unheld).is_empty() {
                return able;
            }
        }
        BTreeSet::new()
    }
}

impl Electorate {
    /// The servers that a vote would elect with each log ending where `end` says: the able ones
    /// with a majority of able voters, on each side, whose logs are no more up to date.
    fn winners(&self, end: impl Fn(u64) -> (u64, u64)) -> BTreeSet<u64> {
        let wins = |(server, voters): &&(u64, super::Voters)| {
            voters.majority(|voter| self.able.contains(&voter) && end(voter) <= end(*server))
        };
        let winners = self.standing.iter().filter(wins);
        winners.map(|(server, _)| *server).collect()
    }
}

impl Report {
    /// The run of `sim` as it stands, whose trace is `records`, for the readings of the write bound
    /// and for nothing else.
    pub(crate) fn so_far(
        sim: &Sim,
        records: Trace,
        last_heal: Instant,
        key_range: fn(&Bytes) -> u64,
    ) -> Self {
        Self::over_a_run(Run {
            seed: 0,
            variants: Variants::from(Variant::Correct),
            policy: sim.policy(),
            header: sim.run_header(),
            history: History::from_trace(&records),
            records,
            last_heal,
            ended: sim.now(),
            isolations: Vec::new(),
            clients: ClientStats::default(),
            ranges: Vec::new(),
            key_range,
            stopped: None,
        })
    }

    /// Whether the time from `from` to `to` is within the write bound for `write`
    /// ([`Owed::Write`]).
    pub(super) fn in_time(&self, write: &Owed, from: Instant, to: Instant) -> bool {
        self.within(election_max() * LIVENESS_TIMEOUTS, write, from, to)
    }

    /// Whether the time from `from` to `to` that counts for what is `owed` is at most `bound`. It is never
    /// more than the true time.
    fn within(&self, bound: Duration, owed: &Owed, from: Instant, to: Instant) -> bool {
        to.duration_since(from) <= bound || self.counted(owed, from, to) <= bound
    }

    /// Whether at `to` there was time left for what is `owed`, which counts from the last heal.
    pub(crate) fn has_time(&self, owed: &Owed, to: Instant) -> bool {
        let (from, bound) = match owed {
            Owed::Write { .. } => (self.last_heal, election_max() * LIVENESS_TIMEOUTS),
            Owed::Thaw { healed, within, .. } => (*healed, *within),
        };
        self.within(bound, owed, from, to)
    }

    /// Whether the time in which `late` had to come was over when the run ended. A run that a check
    /// stopped, or that did not go on ([`go_on`]), can end before that, and then nothing is judged.
    // D-280
    pub(crate) fn time_is_over(&self, late: &Late) -> bool {
        !self.has_time(&late.owed, self.ended)
    }

    /// The ranges of which the write bound asks a write: those with a majority up
    /// ([`Report::ranges_with_a_majority_up`]), but for one that is still frozen and that nobody can let go
    /// ([`Attempted::nobody_ends`]). Its keys take no write before that, and its freeze is not late either.
    // D-280
    pub(super) fn ranges_asked_for_a_write(&self) -> BTreeSet<u64> {
        let live = self.ranges_with_a_majority_up();
        let attempts = attempts_of(&self.records).into_iter();
        let shut = attempts.filter(|one| one.nobody_ends(&live).is_some());
        let shut: BTreeSet<u64> = shut.map(|one| one.name.1).collect();
        &live - &shut
    }

    /// A write to `key`, which `range` serves where the run stopped.
    // D-280
    pub(super) fn write_of_a_key(&self, key: &Bytes, range: u64) -> Owed {
        Owed::Write {
            of: BTreeSet::from([range]),
            keys: BTreeMap::from([(key.clone(), self.last_heal)]),
        }
    }

    /// The first write after the last heal that any of the ranges `of` completes, of those that `counts`
    /// picks: each key from its first call on.
    // D-280
    pub(super) fn first_write_of(
        &self,
        of: BTreeSet<u64>,
        counts: impl Fn(&crate::lin::Op) -> bool,
    ) -> Owed {
        let mut keys: BTreeMap<Bytes, Instant> = BTreeMap::new();
        for op in self.post_heal_writes().filter(|op| counts(op)) {
            let asked = keys.entry(op.op.key().clone()).or_insert(op.call);
            *asked = (*asked).min(op.call);
        }
        Owed::Write { of, keys }
    }

    /// Whom what is `owed` waits for at `at`, the time of `moment`. `None` where no time counts: each key of
    /// a write that a client has asked for is frozen, or nobody can end the freeze, since the attempt is open
    /// and the left range has no majority. `freezes` are the attempts that froze a range.
    // D-280
    fn awaited(
        &self,
        owed: &Owed,
        splits: &[(u64, u64, Bytes, Instant)],
        freezes: &[Attempted],
        moment: &Moment,
        at: Instant,
    ) -> Option<Awaited> {
        match owed {
            Owed::Thaw { one, .. } if at < one.at => Some(Awaited::Winner),
            Owed::Thaw { one, .. } => {
                let range = one.waits_for(at);
                let nobody = range == one.name.0 && !moment.has_a_majority(range);
                (!nobody).then_some(Awaited::Leader(range))
            }
            Owed::Write { keys, .. } => {
                let frozen = |key: &Bytes| {
                    let range = self.serving_at(splits, key, at);
                    freezes.iter().any(|one| one.freezes(range, at))
                };
                let mut asked = (keys.iter()).filter(|(_, asked)| **asked <= at);
                // Where nobody has asked for a write yet, a range that could take one counts.
                let shut = (asked.clone().next()).is_some() && asked.all(|(key, _)| frozen(key));
                (!shut).then_some(Awaited::Winner)
            }
        }
    }

    /// The time from `from` to `to` by the clock that what is `owed` needs: at each moment the fastest
    /// among the servers that count for it just then ([`Moment::servers_for_a_write`],
    /// [`Moment::servers_for_a_thaw`]), and true time where that one is not slow or there is none. While
    /// nobody can do what is owed ([`Report::awaited`]) nothing counts, and what follows counts anew: a write
    /// to a frozen key has its whole time after the thaw. So it is the longest stretch without such a moment.
    fn counted(&self, owed: &Owed, from: Instant, to: Instant) -> Duration {
        let clocks = &self.schedule.drifts;
        let clock = |server: u64| {
            let place = usize::try_from(server - 1).expect("small");
            clocks.get(place).copied().unwrap_or(0)
        };
        let splits = self.splits_taken();
        // The ranges that owe a write, and the freezes that anything here can wait for.
        let (of, freezes) = match owed {
            Owed::Write { of, .. } => {
                let mut freezes = attempts_of(&self.records);
                freezes.retain(|one| one.frozen.is_some_and(|frozen| frozen <= to));
                freezes.retain(|one| one.free.is_none_or(|free| from < free));
                (of.clone(), freezes)
            }
            Owed::Thaw { one, .. } => (BTreeSet::new(), vec![one.clone()]),
        };
        if freezes.is_empty() && !clocks.iter().copied().any(is_slow) {
            return to.duration_since(from);
        }
        let named = freezes.iter().flat_map(|one| [one.name.0, one.name.1]);
        let line = |range: u64| (range, line_of(&splits, range));
        let lines: BTreeMap<u64, Vec<u64>> = of.iter().copied().chain(named).map(line).collect();
        let read: BTreeSet<u64> = lines.values().flatten().copied().collect();
        // When a freeze begins, waits for another leader and is over, and when a key is asked for. Each is
        // the time of a record.
        let mut turns: BTreeSet<Instant> = BTreeSet::new();
        for one in &freezes {
            let ended = one.ended.map(|(at, _)| at);
            turns.extend([Some(one.at), one.frozen, ended, one.free].iter().flatten());
        }
        if let Owed::Write { keys, .. } = owed {
            turns.extend(keys.values());
        }
        let start = self.records.partition_point(|record| record.at <= from);
        let mut moment = Moment::after(&self.records[..start], &read);
        // How many parts per million of true time count, where somebody can do what is owed.
        let rate = |moment: &Moment, at: Instant| -> Option<u128> {
            let servers = match self.awaited(owed, &splits, &freezes, moment, at)? {
                Awaited::Leader(range) => moment.servers_for_a_thaw(&lines[&range]),
                Awaited::Winner => (of.iter())
                    .flat_map(|range| moment.servers_for_a_write(&lines[range]))
                    .collect(),
            };
            let fastest = servers.into_iter().map(clock).max();
            let slow = fastest.filter(|ppm| is_slow(*ppm)).unwrap_or(0);
            Some(u128::try_from(1_000_000 + slow).expect("a clock goes forward"))
        };
        let (mut counted, mut longest) = (0, 0);
        let mut count = |rate: Option<u128>, time: Duration| {
            counted = rate.map_or(0, |rate| counted + time.as_nanos() * rate);
            longest = longest.max(counted);
        };
        let mut at = from;
        let mut now = rate(&moment, from);
        for (i, record) in self.records.iter().enumerate().skip(start) {
            if record.at > to {
                break;
            }
            let votes = (read.iter()).any(|range| says_who_votes(&record.event, *range));
            let crash = matches!(record.event, TraceEvent::NodeCrashed { .. });
            if votes {
                moment = Moment::after(&self.records[..=i], &read);
            } else if crash || range_of(&record.event).is_some_and(|range| read.contains(&range)) {
                moment.follow(std::slice::from_ref(record), &read);
            } else if !turns.contains(&record.at) {
                continue;
            }
            count(now, record.at.duration_since(at));
            at = record.at;
            now = rate(&moment, at);
        }
        count(now, to.duration_since(at));
        Duration::from_nanos(u64::try_from(longest / 1_000_000).expect("a run is short"))
    }

    /// How long after the last heal the first write to `key` completed, if one did.
    #[must_use]
    pub fn time_to_write_after_heal_of(&self, key: &[u8]) -> Option<Duration> {
        self.post_heal_writes()
            .filter(|op| op.op.key().as_ref() == key)
            .filter_map(|op| Some(op.ret?.duration_since(self.last_heal)))
            .min()
    }

    /// The slowest write to `key` after the last heal that did not complete in time, if there is one.
    /// `write` is what the key's range owes ([`Report::write_of_a_key`]).
    pub(super) fn slowest_over_the_bound(&self, key: &Bytes, write: &Owed) -> Option<Duration> {
        self.post_heal_writes()
            .filter(|op| op.op.key() == key)
            .filter_map(|op| Some((op.call.max(self.last_heal), op.ret?)))
            .filter(|(from, ret)| !self.in_time(write, *from, *ret))
            .map(|(from, ret)| ret.duration_since(from))
            .max()
    }

    /// Whether the run has to go on: `late`, a reading of what is owed after the last heal, finds
    /// something, and each range of which it does has time left by the clock that it needs. Something
    /// that is found of a range without any is final, and the run ends with it.
    fn waits(&self, late: impl Fn(&Self) -> Vec<Late>) -> bool {
        let late = late(self);
        !late.is_empty() && !late.iter().any(|late| self.time_is_over(late))
    }
}

/// Goes on with a run whose settling time is over, in steps of a maximum election timeout, for as
/// long as something is late, a write or the end of a freeze, and has time left (`Report::waits`). It
/// says how much longer than its settling time the run went on.
/// `drifts` are the servers' clocks, `frozen` says whether a merge held a range frozen at the last heal
/// or after it, `stopped` whether a check has stopped the run, `so_far` makes a report of the trace,
/// `late` is the reading that the run's check asks, and `advance` moves the run on and says whether it
/// still goes.
///
/// A run with neither a slow clock nor such a freeze ends where it did. So does one with a slow clock alone
/// of which liveness is not asked, since its policy is not the uniform one (D-016). None of them is read here,
/// so its trace is not copied (D-264). The end of a freeze is asked for under every policy, and a run goes on
/// for it under every one: it would end before the time of the freeze does.
pub(crate) fn go_on(
    sim: &mut Sim,
    drifts: &[i64],
    frozen: bool,
    stopped: bool,
    so_far: impl FnOnce(&Sim, Trace) -> Report,
    late: impl Fn(&Report) -> Vec<Late>,
    mut advance: impl FnMut(&mut Sim, Duration) -> bool,
) -> Duration {
    let slow = sim.policy() == Policy::Uniform && drifts.iter().copied().any(is_slow);
    if stopped || !(slow || frozen) {
        return Duration::ZERO;
    }
    let from = sim.now();
    let mut report = so_far(sim, sim.trace().into());
    let mut goes = true;
    while goes && report.waits(&late) {
        goes = advance(sim, election_max());
        let more = sim.trace_from(report.records.len());
        report.records = report.records.with(|records| records.extend(more));
        report.history = History::from_trace(&report.records);
        report.ended = sim.now();
    }
    report.ended.duration_since(from)
}

/// Why a run goes on past its settling time (`go_on`).
// D-280
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GoesOnFor {
    /// A range that only a server with a slow clock can win.
    ASlowClock,
    /// A range that a merge held frozen when the last fault healed, or after that. A slow clock can be there
    /// too.
    AFreeze,
}

impl GoesOnFor {
    /// How many of `seeds` runs may go on for it.
    ///
    /// For a slow clock two and one in 250: a slow clock that nobody can do without is rare. Of seeds 0 to 999
    /// none did in the one-group sweep, the node's and the sharded one, and one did on the sharded sweep's
    /// plain schedule (577).
    ///
    /// For a freeze one and three in 1,000. The draw has each merge over before the last heal
    /// (`crate::shard::merges::OVER_WITHIN`), and on seeds 0 to 999 no freeze lasted to it. None of 1,000 says
    /// with 95 in 100 that fewer than three in 1,000 do. More of them would say that the draw's rule fails.
    #[must_use]
    pub fn at_most(self, seeds: u64) -> u64 {
        match self {
            Self::ASlowClock => 2 + seeds / 250,
            Self::AFreeze => 1 + seeds * 3 / 1000,
        }
    }
}

/// Prints the runs of `scenario`'s sweep over `seeds` seeds that went on for `why` ([`Report::went_on`]) and
/// asserts that they are few.
///
/// # Panics
///
/// Where more did than [`GoesOnFor::at_most`] says.
pub fn few_went_on(scenario: &str, seeds: u64, why: GoesOnFor, went_on: &BTreeMap<u64, Duration>) {
    let count = went_on.len() as u64;
    let (long, short) = match why {
        GoesOnFor::ASlowClock => ("a range that only a slow clock can win", "a slow clock"),
        GoesOnFor::AFreeze => ("a freeze that outlasted the last heal", "a freeze"),
    };
    println!(
        "{scenario}: runs that went on for {long}: {count} of {seeds} seeds, as seed and time: {went_on:?}"
    );
    assert!(
        count <= why.at_most(seeds),
        "{scenario}: {count} of {seeds} runs went on for {short}"
    );
}

#[cfg(test)]
mod tests {
    //! The rule on runs written by hand: one group of three servers whose last fault healed at
    //! 0. Server 1's store is refused, so servers 2 and 3 need each other's vote. Some runs split
    //! a range off it, and one splits another range off that one.

    use super::*;
    use ananke_env::sim::SimConfig;
    use ananke_env::{ClientOp, ClientResult, NodeId, RangeCause, RangeState, RecoveredAs};
    use ananke_raft::apply::user_key;
    use ananke_raft::node::SINGLE_GROUP;

    use crate::lin::Op;
    use crate::shard::merges::{
        FREE_WITHIN, Freezes, Lost, late_thaws, left_out, over_after_the_heal,
    };

    fn ms(n: u64) -> Instant {
        Instant::from_nanos(n * 1_000_000)
    }

    fn record(at: Instant, server: u64, event: TraceEvent) -> TraceRecord {
        TraceRecord {
            at,
            decided: at,
            node: Some(NodeId::new(u32::try_from(server).expect("small"))),
            event,
        }
    }

    fn append(at: Instant, server: u64, range: u64, index: u64) -> TraceRecord {
        let event = TraceEvent::RaftAppend {
            server,
            range,
            index,
            entry_term: 1,
            hash: index,
        };
        record(at, server, event)
    }

    /// The replica that `server` makes of `range` at `at`, with an empty log.
    fn made(at: u64, server: u64, range: u64, parent: Option<u64>) -> TraceRecord {
        let event = TraceEvent::RangeCreated {
            range,
            cause: parent.map_or(RangeCause::Bootstrap, |_| RangeCause::Split),
            parent,
            start: Bytes::new(),
            end: Bytes::new(),
            generation: 1,
            voters: vec![1, 2, 3],
            floor_index: 0,
            floor_term: 0,
            incarnation: 1,
        };
        record(ms(at), server, event)
    }

    /// What `server` traces when it applies the split of `right` from `range`: from then on it has a
    /// replica of `right`. The keys from `r` on move there.
    fn split(at: u64, server: u64, range: u64, right: u64) -> [TraceRecord; 2] {
        let event = TraceEvent::RangeSplit {
            range,
            right,
            key: user_key(b"r"),
            index: 5,
        };
        [
            record(ms(at), server, event),
            made(at, server, right, Some(range)),
        ]
    }

    /// `run` with `more` in its trace, each record behind those of its time.
    fn with(mut run: Report, more: impl IntoIterator<Item = TraceRecord>) -> Report {
        for record in more {
            let at = (run.records).partition_point(|other| other.at <= record.at);
            run.records = run.records.with(|records| records.insert(at, record));
        }
        run
    }

    /// A put that its client called at `call`.
    fn put(key: &'static str, call: u64, ret: Option<u64>) -> Op {
        Op {
            process: 1,
            seq: call,
            call: ms(call),
            ret: ret.map(ms),
            op: ClientOp::Put {
                key: Bytes::from_static(key.as_bytes()),
                value: Bytes::from_static(b"v"),
            },
            result: ret.map(|_| ClientResult::Done),
        }
    }

    /// The run that stops at `ended`: the servers' clocks are wrong by `drifts`, and the logs of
    /// servers 2 and 3 end at `logs` when the fault heals. Server 1's store is refused 90 ms
    /// later, as on seed 577.
    fn run(drifts: [i64; 3], logs: [u64; 2], ops: Vec<Op>, ended: u64) -> Report {
        run_of(&[SINGLE_GROUP], drifts, logs, ops, ended)
    }

    /// [`run`], with a replica of each of `ranges` on each server whose log is not empty.
    fn run_of(
        ranges: &[u64],
        drifts: [i64; 3],
        logs: [u64; 2],
        ops: Vec<Op>,
        ended: u64,
    ) -> Report {
        let mut sim = Sim::new(SimConfig::new(0));
        for drift in drifts {
            sim.add_node_with_clock(0, drift);
        }
        let mut records = Vec::new();
        for &range in ranges {
            for (server, last) in [(1, 9), (2, logs[0]), (3, logs[1])] {
                records.extend((last > 0).then(|| made(0, server, range, None)));
                records.extend((1..=last).map(|index| append(ms(0), server, range, index)));
            }
        }
        let reason = "a table the manifest names is gone".to_owned();
        records.push(record(
            ms(90),
            1,
            TraceEvent::RaftRefused { server: 1, reason },
        ));
        for &range in ranges {
            let of_the_range = TraceEvent::RaftReplicaRefused { server: 1, range };
            records.push(record(ms(90), 1, of_the_range));
        }
        Report {
            last_heal: ms(0),
            ended: ms(ended),
            history: History {
                ops,
                ..History::default()
            },
            ..Report::so_far(&sim, records.into(), ms(0), |_| SINGLE_GROUP)
        }
    }

    /// Server 2 runs at a quarter of the true rate, and the others are fast.
    const SLOW: [i64; 3] = [300_000, -750_000, 300_000];
    /// The same clocks with a moderate error, the largest that is drawn.
    const MODERATE: [i64; 3] = [100_000, -100_000, 100_000];
    /// Server 2's log is the longer one, so it alone can win.
    const ONLY_SERVER_2: [u64; 2] = [8, 5];

    /// Server 3 has the slow clock instead.
    const SLOW_3: [i64; 3] = [300_000, 300_000, -750_000];
    /// The range on the right of [`SINGLE_GROUP`] once that is split, and the one split off this.
    const RIGHT: u64 = SINGLE_GROUP + 1;
    const NEXT: u64 = SINGLE_GROUP + 2;

    fn waits(run: &Report) -> bool {
        run.waits(Report::late_writes)
    }

    /// [`run`] with [`RIGHT`] split off before the heal. Servers 1 and 2 have a replica of it with
    /// four entries, and server 3 has not applied the split.
    fn run_split(drifts: [i64; 3], logs: [u64; 2], ops: Vec<Op>, ended: u64) -> Report {
        let on = |server| {
            let entries = (1..=4).map(move |index| append(ms(0), server, RIGHT, index));
            split(0, server, SINGLE_GROUP, RIGHT)
                .into_iter()
                .chain(entries)
        };
        with(
            run(drifts, logs, ops, ended),
            [1, 2].into_iter().flat_map(on),
        )
    }

    /// [`run`] with [`RIGHT`] split off and merged into [`SINGLE_GROUP`] again before the heal. The log of
    /// [`RIGHT`] ended at `rights` on servers 2 and 3.
    fn run_merged(logs: [u64; 2], rights: [u64; 2], ret: u64) -> Report {
        let on = |(server, last)| {
            let entries = (1..=last).map(move |index| append(ms(0), server, RIGHT, index));
            let split = split(0, server, SINGLE_GROUP, RIGHT).into_iter();
            split.chain(entries)
        };
        let halves = [(1, 4), (2, rights[0]), (3, rights[1])]
            .into_iter()
            .flat_map(on);
        with(
            run(SLOW, logs, vec![put("r", 0, Some(ret))], 8000),
            halves.chain([merged(0, 9)]),
        )
    }

    /// Server 2 merges [`RIGHT`] into [`SINGLE_GROUP`] at `at`, for the attempt that began at index `begun`.
    fn merged(at: u64, begun: u64) -> TraceRecord {
        let event = TraceEvent::RangeMerged {
            range: SINGLE_GROUP,
            right: RIGHT,
            begun,
            index: 10,
            right_index: 4,
            right_generation: 1,
            right_applied: 4,
        };
        record(ms(at), 2, event)
    }

    /// A write that any of the ranges `of` could complete, of which nobody has asked for a key yet.
    fn a_write<const N: usize>(of: [u64; N]) -> Owed {
        Owed::Write {
            of: BTreeSet::from(of),
            keys: BTreeMap::new(),
        }
    }

    /// How many microseconds of the time from the heal to `to` count for a write to `range`.
    fn counted(run: &Report, range: u64, to: u64) -> u128 {
        run.counted(&a_write([range]), ms(0), ms(to)).as_micros()
    }

    /// Ten timeouts of the clock that the range needs: its first 90 ms, in which server 1 could
    /// still win, count whole, and what follows counts a quarter. So the 2 s are over 7.73 s
    /// after the heal. Until then the run goes on, and a write that completes is in time. After
    /// that the range fails, with a write that came too late and with none.
    #[test]
    fn a_range_that_only_a_slow_clock_can_win_has_ten_timeouts_of_that_clock() {
        let none = || vec![put("k", 10, None)];
        for ended in [2200, 5000, 7730] {
            let run = run(SLOW, ONLY_SERVER_2, none(), ended);
            assert!(run.liveness().is_err(), "{ended}: it has no write");
            assert!(waits(&run), "{ended}: it has time left");
        }
        let over = run(SLOW, ONLY_SERVER_2, none(), 7731);
        assert!(!waits(&over));
        assert_eq!(
            over.liveness().unwrap_err(),
            "liveness: no client write to k completed after the last heal at Instant(0ns)"
        );
        let silent = run(SLOW, ONLY_SERVER_2, Vec::new(), 7731);
        assert!(!waits(&silent));
        assert_eq!(
            silent.liveness().unwrap_err(),
            "liveness: no client write completed after the last heal at Instant(0ns)"
        );
        let written = |ret| run(SLOW, ONLY_SERVER_2, vec![put("k", 0, Some(ret))], 8000);
        assert_eq!(written(7730).liveness(), Ok(()));
        assert!(!waits(&written(7730)));
        assert_eq!(
            written(7731).liveness().unwrap_err(),
            "liveness: the slowest client write to k after the last heal took 7.731s from its own call, over 2s"
        );
    }

    /// Server 3 has the longer log and a fast clock, or the two logs are equal: the 2 s are true
    /// time, although server 2's clock is slow. The run ends as it did, and a write after 2.1 s
    /// is late.
    #[test]
    fn a_range_that_a_fast_server_can_win_has_two_seconds_of_true_time() {
        for logs in [[5, 8], [8, 8]] {
            assert!(!waits(&run(SLOW, logs, vec![put("k", 10, None)], 2200)));
            let late = run(SLOW, logs, vec![put("k", 0, Some(2100))], 2200);
            assert_eq!(
                late.liveness().unwrap_err(),
                "liveness: the slowest client write to k after the last heal took 2.1s from its own call, over 2s"
            );
        }
        // From the moment on at which server 3's log has caught up, it can win too.
        let mut caught_up = run(SLOW, ONLY_SERVER_2, vec![put("k", 10, None)], 2900);
        caught_up.records = caught_up.records.with(|records| {
            records.extend((6..=8).map(|i| append(ms(1000), 3, SINGLE_GROUP, i)));
        });
        // 90 ms, a quarter of the 910 ms that follow, and 1.6825 s.
        assert!(!waits(&caught_up));
        caught_up.ended = ms(2682);
        assert!(waits(&caught_up));
    }

    /// The run goes on for what the reading finds, and for nothing else. Only server 2 can win either
    /// of the two ranges. The first has its write, and the second was only read from, so no reading
    /// asks a write of it. With a write that is still open one does.
    #[test]
    fn a_run_goes_on_only_for_a_range_that_is_late() {
        const OTHER: u64 = SINGLE_GROUP + 1;
        let read = Op {
            op: ClientOp::Get {
                key: Bytes::from_static(b"other"),
            },
            ..put("other", 10, None)
        };
        let ops = vec![put("k", 10, Some(60)), read];
        let mut run = run_of(&[SINGLE_GROUP, OTHER], SLOW, ONLY_SERVER_2, ops, 2200);
        run.key_range = |key| SINGLE_GROUP + u64::from(key.as_ref() == b"other");
        assert_eq!(
            run.ranges_with_a_majority_up(),
            BTreeSet::from([SINGLE_GROUP, OTHER])
        );
        assert_eq!(run.liveness(), Ok(()));
        assert!(!waits(&run));
        run.history.ops.push(put("other", 11, None));
        assert!(run.liveness().is_err());
        assert!(waits(&run));
    }

    /// Server 3 has no replica of the range, and nothing says that a split will make one. So a write
    /// that takes 5 s is late, though server 3 could vote for server 2 and make it the leader.
    #[test]
    fn a_voter_without_a_replica_does_not_make_the_bound_longer() {
        let written = run(SLOW, [8, 0], vec![put("k", 0, Some(5000))], 5200);
        assert_eq!(
            written.liveness().unwrap_err(),
            "liveness: the slowest client write to k after the last heal took 5s from its own call, over 2s"
        );
        assert!(!waits(&run(SLOW, [8, 0], vec![put("k", 10, None)], 2200)));
    }

    /// Server 3 has no replica of the right half, since it has not applied the split. Only server 2
    /// can win the range that was split, and so bring server 3 the entry. The right half has ten
    /// timeouts of server 2's clock.
    #[test]
    fn a_right_half_that_waits_for_a_replica_has_the_time_of_the_range_it_was_split_from() {
        let written = |ret| run_split(SLOW, ONLY_SERVER_2, vec![put("r", 0, ret)], 8000);
        assert_eq!(written(Some(7730)).liveness(), Ok(()));
        assert!(written(Some(7731)).liveness().is_err());
        let mut none = written(None);
        assert!(!waits(&none));
        none.ended = ms(7730);
        assert!(waits(&none));
    }

    /// Behind a merge the left range holds the right one's keys, so its servers alone say how long a write
    /// to them may take: ten timeouts of server 2's clock where that server alone can win the left range,
    /// and two seconds where a fast one can. The servers of the range that has ended say nothing, though
    /// they are others in both cases.
    // D-280
    #[test]
    fn behind_a_merge_the_servers_of_the_left_range_say_how_long_a_write_may_take() {
        let slow = |ret| run_merged(ONLY_SERVER_2, [4, 5], ret);
        assert_eq!(
            slow(7730).final_range_of(&Bytes::from_static(b"r")),
            SINGLE_GROUP
        );
        assert_eq!(slow(7730).liveness_by_final_range(), Ok(()));
        assert!(slow(7731).liveness_by_final_range().is_err());
        assert_eq!(slow(7730).liveness(), Ok(()));
        let fast = |ret| run_merged([5, 8], [5, 4], ret);
        assert_eq!(fast(2000).liveness_by_final_range(), Ok(()));
        assert!(fast(2001).liveness_by_final_range().is_err());
        assert!(fast(2001).liveness().is_err());
    }

    /// The same right half beside a range that a fast server can win: server 2, or server 3, which
    /// has the longer log of that range.
    #[test]
    fn a_right_half_beside_a_range_that_a_fast_server_can_win_has_two_seconds() {
        for (drifts, logs) in [(SLOW_3, ONLY_SERVER_2), (SLOW, [5, 8])] {
            let run = run_split(drifts, logs, vec![put("r", 0, Some(2100))], 2200);
            assert!(run.liveness().unwrap_err().contains("write to r"));
            assert!(!waits(&run));
        }
    }

    /// After 1 s server 3 has the whole log of the range that was split, and still no replica of the
    /// right half. Nothing slow is in its way any more, so true time counts: 90 ms, a quarter of 910
    /// ms, and all of what follows.
    #[test]
    fn a_right_half_that_lacks_a_replica_though_its_node_has_the_log_has_true_time() {
        let caught_up = (6..=8).map(|index| append(ms(1000), 3, SINGLE_GROUP, index));
        let run = run_split(SLOW, ONLY_SERVER_2, vec![put("r", 10, None)], 2683);
        let mut run = with(run, caught_up);
        assert_eq!(counted(&run, RIGHT, 2682), 1_999_500);
        assert!(!waits(&run));
        run.ended = ms(2682);
        assert!(waits(&run));
    }

    /// Server 3's replica of the right half is there and may not vote. That is no wait for a
    /// replica, so true time counts, though only server 2 can win the range that was split.
    #[test]
    fn a_right_half_that_nobody_can_win_with_every_replica_there_has_true_time() {
        let quarantined = TraceEvent::RaftReseeded {
            server: 3,
            range: RIGHT,
        };
        let made = split(0, 3, SINGLE_GROUP, RIGHT);
        let more = made.into_iter().chain([record(ms(0), 3, quarantined)]);
        let run = with(run_split(SLOW, ONLY_SERVER_2, Vec::new(), 2200), more);
        assert_eq!(counted(&run, SINGLE_GROUP, 2000), 567_500);
        assert_eq!(counted(&run, RIGHT, 2000), 2_000_000);
    }

    /// Two splits in a row, neither applied by server 3 when the fault heals. The time counts by the
    /// first range up the line that lacks no replica. Each time server 3 has a range's log it can
    /// win that range, and true time counts until it applies the split.
    #[test]
    fn a_right_half_of_a_right_half_waits_for_one_split_after_the_other() {
        let before = [1, 2].into_iter().flat_map(|server| {
            let entries = (1..=4).map(move |index| append(ms(0), server, NEXT, index));
            split(0, server, RIGHT, NEXT).into_iter().chain(entries)
        });
        let entries = |at, range, last| (1..=last).map(move |i| append(ms(at), 3, range, i));
        let later = entries(1000, SINGLE_GROUP, 8)
            .chain(split(1200, 3, SINGLE_GROUP, RIGHT))
            .chain(entries(2000, RIGHT, 4))
            .chain(split(2300, 3, RIGHT, NEXT))
            .chain(entries(3000, NEXT, 4));
        let run = run_split(SLOW, ONLY_SERVER_2, Vec::new(), 3100);
        let run = with(run, before.chain(later));
        let found = [1000, 1200, 2000, 2300, 3000, 3100].map(|to| counted(&run, NEXT, to));
        assert_eq!(
            found,
            [317_500, 517_500, 717_500, 1_017_500, 1_192_500, 1_292_500]
        );
    }

    /// Of a span that a split has cut, either part can complete the write. Server 3 can win the
    /// right half and is fast, so the span has 2 s, though the range on the left alone has more.
    #[test]
    fn a_span_that_a_split_cut_has_the_time_of_its_fastest_part() {
        let entries = (1..=5).map(|index| append(ms(0), 3, RIGHT, index));
        let made = split(0, 3, SINGLE_GROUP, RIGHT);
        let run = run_split(SLOW, ONLY_SERVER_2, Vec::new(), 2200);
        let run = with(run, made.into_iter().chain(entries));
        assert_eq!(counted(&run, SINGLE_GROUP, 2000), 567_500);
        let both = a_write([SINGLE_GROUP, RIGHT]);
        assert_eq!(run.counted(&both, ms(0), ms(2000)), Duration::from_secs(2));
    }

    /// Server 3's replica is refused after 100 ms and is back after 1.5 s. Between the two nobody can
    /// win, and that time counts whole. So the 2 s are over after 3.53 s, and not after 7.73 s.
    #[test]
    fn a_range_that_nobody_can_win_for_a_while_has_true_time_for_that_while() {
        let refused = TraceEvent::RaftReplicaRefused {
            server: 3,
            range: SINGLE_GROUP,
        };
        let back = TraceEvent::RaftRecovered {
            server: 3,
            range: SINGLE_GROUP,
            term: 1,
            applied: 5,
            last_index: 5,
            incarnation: 1,
            state: RecoveredAs::Neither,
        };
        let more = [record(ms(100), 3, refused), record(ms(1500), 3, back)];
        let run = with(run(SLOW, ONLY_SERVER_2, Vec::new(), 4000), more);
        assert_eq!(counted(&run, SINGLE_GROUP, 3530), 2_000_000);
    }

    /// One key is late for good, in a range that a fast server can win, and one has time left, in a
    /// range that only the slow one can win. The run ends with the first.
    #[test]
    fn a_run_ends_with_the_first_range_that_has_no_time_left() {
        let ops = vec![put("k", 10, None), put("other", 11, None)];
        let mut run = run_of(&[SINGLE_GROUP, RIGHT], SLOW, ONLY_SERVER_2, ops, 2200);
        run.key_range = |key| SINGLE_GROUP + u64::from(key.as_ref() == b"other");
        assert!(waits(&run));
        let longer = (6..=8).map(|index| append(ms(95), 3, RIGHT, index));
        let run = with(run, longer);
        assert!(run.liveness().is_err());
        assert!(!waits(&run));
    }

    /// Without a slow clock nothing changes, whichever server the range needs.
    #[test]
    fn a_range_without_a_slow_clock_has_two_seconds_of_true_time() {
        for drifts in [[0; 3], MODERATE] {
            let none = run(drifts, ONLY_SERVER_2, vec![put("k", 10, None)], 2200);
            assert!(!waits(&none));
            let late = run(drifts, ONLY_SERVER_2, vec![put("k", 0, Some(2001))], 2200);
            assert!(late.liveness().is_err());
        }
    }

    /// What `draw_clocks` draws is slow or is not, with nothing near the line between the two,
    /// and one server in three is slow on a quarter of the seeds. The membership scenario draws
    /// its clocks on its own, and none is slow.
    #[test]
    fn a_quarter_of_the_seeds_has_one_slow_clock() {
        let mut slow = 0;
        for seed in 0..1000 {
            let drifts = super::super::Schedule::draw(seed).drifts;
            let of_seed = drifts.iter().filter(|ppm| is_slow(**ppm)).count();
            assert!(of_seed <= 1, "seed {seed}");
            slow += of_seed;
            assert!(
                drifts
                    .iter()
                    .all(|ppm| *ppm <= -650_000 || *ppm >= -100_000)
            );
            let changing = crate::membership::Schedule::draw(seed).drifts;
            assert!(!changing.into_iter().any(is_slow), "seed {seed}");
        }
        assert!((200..=300).contains(&slow), "{slow} of 1000 seeds");
    }

    /// A run of [`SINGLE_GROUP`] and [`RIGHT`] beside it, whose log ends at `logs` on servers 2 and 3. `led` says
    /// who led each of the two and until when. A merge froze [`RIGHT`] as it began, at `froze`, or began at the
    /// start and froze nothing. It was given up at `over` and let [`RIGHT`] go at `free`. `ended` is when the
    /// run ended.
    fn run_frozen(
        drifts: [i64; 3],
        logs: [u64; 2],
        led: [Option<(u64, u64)>; 2],
        (froze, over, free): (Option<u64>, Option<u64>, Option<Instant>),
        ended: u64,
    ) -> Report {
        let voters = vec![1, 2, 3];
        let begun = TraceEvent::RangeDescriptor {
            range: SINGLE_GROUP,
            index: 7,
            applied: 7,
            start: Bytes::new(),
            end: user_key(b"r"),
            generation: 2,
            voters: voters.clone(),
            state: RangeState::Merging {
                right: RIGHT,
                right_generation: 1,
                begun: 7,
            },
        };
        let frozen = TraceEvent::RangeSubsumed {
            range: RIGHT,
            into: SINGLE_GROUP,
            begun: 7,
            index: 5,
            generation: 2,
            voters,
        };
        let given_up = TraceEvent::RangeMergeAborted {
            range: SINGLE_GROUP,
            right: RIGHT,
            begun: 7,
            index: 8,
        };
        let let_go = TraceEvent::RangeUnfrozen {
            range: RIGHT,
            from: SINGLE_GROUP,
            begun: 7,
            subsumed: 5,
            index: 6,
        };
        let mut more = vec![record(ms(froze.unwrap_or(0)), 2, begun)];
        more.extend(froze.map(|at| record(ms(at), 2, frozen)));
        more.extend(over.map(|at| record(ms(at), 2, given_up)));
        more.extend(free.map(|at| record(at, 2, let_go)));
        for (range, led) in [SINGLE_GROUP, RIGHT].into_iter().zip(led) {
            let Some((server, until)) = led else { continue };
            let leader = TraceEvent::RaftLeader {
                server,
                range,
                term: 1,
                last_index: 5,
            };
            let steps_down = TraceEvent::RaftTerm {
                server,
                range,
                term: 2,
                role: "follower",
                received: None,
            };
            more.extend([
                record(ms(0), server, leader),
                record(ms(until), server, steps_down),
            ]);
        }
        let mut run = run_of(&[SINGLE_GROUP, RIGHT], drifts, logs, Vec::new(), ended);
        run.key_range = |key| SINGLE_GROUP + u64::from(key.as_ref() == b"r");
        with(run, more)
    }

    /// What the check says of the freezes of `run`, whose last fault healed at `healed`, and whether the run
    /// goes on for one.
    fn verdict(run: &Report, healed: u64) -> (bool, bool) {
        let held = over_after_the_heal(run, ms(healed)).is_ok();
        (held, run.waits(|run| late_thaws(run, ms(healed))))
    }

    /// [`FREE_WITHIN`] in milliseconds. Under server 2's clock of [`SLOW`] it is four times as long.
    fn within() -> u64 {
        u64::try_from(FREE_WITHIN.as_millis()).expect("small")
    }

    /// The end of a run in which the time of a freeze is over by every server's clock, in milliseconds.
    fn long_over() -> u64 {
        5 * within()
    }

    const TRUE_CLOCKS: [i64; 3] = [0; 3];
    /// Either of servers 2 and 3 can win.
    const EITHER: [u64; 2] = [5, 5];
    /// A leader that never steps down.
    const FOR_GOOD: u64 = 60_000;

    /// The run's half of the order of the bounds with true clocks. A range that is frozen when the last fault
    /// heals, or that freezes after that, is let go in time. One that was let go before the heal is no matter
    /// here, and neither is an attempt that froze nothing.
    #[test]
    fn a_freeze_that_outlasts_the_last_heal_ends_in_time() {
        let limit = ms(1_000) + FREE_WITHIN;
        let late = limit + Duration::from_nanos(1);
        let of = |froze, free| {
            let led = [Some((2, FOR_GOOD)); 2];
            run_frozen(TRUE_CLOCKS, EITHER, led, (froze, froze, free), long_over())
        };
        let judged = |froze, free| verdict(&of(froze, free), 1_000);
        assert_eq!(judged(Some(200), Some(ms(999))), (true, false), "over");
        assert_eq!(judged(None, None), (true, false), "nothing was frozen");
        for froze in [Some(900), Some(1_300)] {
            assert_eq!(judged(froze, Some(limit)), (true, false), "just in time");
            assert_eq!(judged(froze, Some(late)), (false, false), "too late");
            assert_eq!(judged(froze, None), (false, false), "never let go");
            // The range loses a majority of its replicas. If somebody let it go after all, it had one.
            let lost = |free| {
                let refused = TraceEvent::RaftReplicaRefused {
                    server: 3,
                    range: RIGHT,
                };
                let run = with(of(froze, free), [record(ms(3_000), 3, refused)]);
                verdict(&run, 1_000).0
            };
            assert!(lost(None) && !lost(Some(late)), "nobody could, or late");
        }
    }

    /// Behind the attempt's end the frozen range's leader waits by its own clock. So under one that runs at a
    /// quarter of the true rate the time is four times as long, though server 3 could win. Until then the run
    /// goes on and nothing is judged, and a freeze that never ends is found as soon as the time is over. A
    /// leader with a fast clock has the time as it is, though the left range's is slow.
    #[test]
    fn a_freeze_under_a_slow_leader_has_the_time_of_that_leaders_clock() {
        let judged = |leader, free: Option<u64>, ended| {
            let led = [Some((2, FOR_GOOD)), Some((leader, FOR_GOOD))];
            let run = run_frozen(SLOW, EITHER, led, (Some(0), Some(0), free.map(ms)), ended);
            verdict(&run, 0)
        };
        let (fast, slow) = (within(), 4 * within());
        for free in [3_000, slow] {
            assert_eq!(judged(2, Some(free), long_over()), (true, false), "{free}");
        }
        assert_eq!(
            judged(2, Some(slow + 1), long_over()),
            (false, false),
            "late"
        );
        assert_eq!(judged(2, None, 3_000), (true, true), "it has time left");
        assert_eq!(judged(2, None, slow), (true, true), "just");
        assert_eq!(judged(2, None, slow + 1), (false, false), "never let go");
        assert_eq!(judged(3, Some(fast), 3_000), (true, false), "in time");
        assert_eq!(judged(3, Some(3_000), 3_000), (false, false), "too late");
        assert_eq!(judged(3, None, fast), (true, true), "it has time left");
        assert_eq!(judged(3, None, fast + 1), (false, false), "never let go");
    }

    /// Where nobody leads the frozen range, the time counts by the clock of the servers that can win it, as for
    /// a write. Where only server 2 can, its first 90 ms count whole, in which server 1 could still win.
    #[test]
    fn a_frozen_range_that_nobody_leads_has_the_time_of_the_servers_that_can_win_it() {
        let judged = |logs, led, free| {
            let freeze = (Some(0), Some(0), Some(ms(free)));
            verdict(&run_frozen(SLOW, logs, [None, led], freeze, long_over()), 0).0
        };
        let (fast, slow) = (within(), 4 * within() - 270);
        assert!(judged(ONLY_SERVER_2, None, slow), "just in time");
        assert!(!judged(ONLY_SERVER_2, None, slow + 1), "too late");
        assert!(judged(EITHER, None, fast), "in time");
        assert!(!judged(EITHER, None, fast + 1), "server 3 could win");
        // The slow leader has gone after a second, of which a quarter counts.
        let led = Some((2, 1_000));
        assert!(judged(EITHER, led, fast + 750), "in time");
        assert!(!judged(EITHER, led, fast + 751), "too late");
        // One whose node crashed before the heal leads no more, though no record says that it stepped down.
        let after = |crash: Option<u64>| {
            let freeze = (Some(0), Some(0), Some(ms(fast + 101)));
            let led = [None, Some((2, 5_200))];
            let run = run_frozen(SLOW, EITHER, led, freeze, 5_200);
            let node = NodeId::new(2);
            let crash = crash.map(|at| record(ms(at), 2, TraceEvent::NodeCrashed { node }));
            verdict(&with(run, crash), 100).0
        };
        assert!(after(None), "by the clock of the slow leader");
        assert!(!after(Some(50)), "server 3 could win");
    }

    /// While the attempt is open the left range's leader alone can end it, when it has waited by its own clock.
    /// So the time counts by that clock until the end, and from then on by the clock of the frozen range's
    /// leader, which is fast here. A left range that nobody leads waits for a server that can win it, and what
    /// was before the attempt counts whole.
    // D-280
    #[test]
    fn a_freeze_whose_attempt_is_open_has_the_time_of_the_left_ranges_leader() {
        let judged = |leader: Option<u64>, over, free: Option<u64>, ended| {
            let led = [leader, Some(3)].map(|server| server.map(|server| (server, FOR_GOOD)));
            let freeze = (Some(0), over, free.map(ms));
            verdict(&run_frozen(SLOW, ONLY_SERVER_2, led, freeze, ended), 0)
        };
        let (fast, slow) = (within(), 4 * within());
        let given_up = |leader, at| judged(leader, Some(at), Some(at), long_over());
        assert_eq!(given_up(Some(2), 3_000), (true, false), "a slow leader");
        assert_eq!(given_up(Some(2), slow), (true, false), "just in time");
        assert_eq!(given_up(Some(2), slow + 1), (false, false), "too late");
        assert_eq!(given_up(Some(3), fast), (true, false), "a fast one");
        assert_eq!(given_up(Some(3), 3_000), (false, false), "too late");
        assert_eq!(given_up(None, slow - 270), (true, false), "server 2 can");
        assert_eq!(given_up(None, slow - 269), (false, false), "too late");
        let open = |leader, ended| judged(Some(leader), None, None, ended);
        assert_eq!(open(2, slow), (true, true), "it has time left");
        assert_eq!(open(2, slow + 1), (false, false), "it never ends it");
        assert_eq!(open(3, fast + 1), (false, false), "nor does a fast one");
        // A quarter of the first 200 ms, and all of what follows.
        let after = |free| judged(Some(2), Some(200), free, long_over());
        assert_eq!(after(Some(fast + 150)), (true, false), "just in time");
        assert_eq!(after(Some(fast + 151)), (false, false), "too late");
        assert_eq!(after(None), (false, false), "never let go");
        let later = |free| {
            let led = [Some((2, FOR_GOOD)); 2];
            let freeze = (Some(1_000), Some(1_000), Some(ms(free)));
            verdict(&run_frozen(SLOW, EITHER, led, freeze, long_over()), 0)
        };
        assert_eq!(later(slow - 3_000), (true, false), "just in time");
        assert_eq!(later(slow - 2_999), (false, false), "too late");
    }

    /// Server 3's replica of `range` is refused at `at`. Server 1's was before, so then `range` has lost the
    /// data of a majority.
    fn lost(at: u64, range: u64) -> TraceRecord {
        record(
            ms(at),
            3,
            TraceEvent::RaftReplicaRefused { server: 3, range },
        )
    }

    /// Server 3 has its replica of `range` again from `at` on.
    fn back(at: u64, range: u64) -> TraceRecord {
        let event = TraceEvent::RaftRecovered {
            server: 3,
            range,
            term: 1,
            applied: 5,
            last_index: 5,
            incarnation: 1,
            state: RecoveredAs::Neither,
        };
        record(ms(at), 3, event)
    }

    /// Nobody can end an open attempt whose left range has lost the data of a majority. So the freeze is no
    /// finding for as long as that is so, and the run does not go on for it. With the majority there the same
    /// trace is a finding.
    // D-280
    #[test]
    fn a_freeze_whose_left_range_lost_its_majority_is_not_late_while_the_attempt_is_open() {
        for drifts in [TRUE_CLOCKS, SLOW] {
            let open = |lost: Option<TraceRecord>| {
                let led = [Some((2, FOR_GOOD)), Some((3, FOR_GOOD))];
                let run = run_frozen(drifts, EITHER, led, (Some(0), None, None), long_over());
                let run = with(run, lost);
                let left_out: Vec<Lost> = left_out(&run).into_iter().map(|(_, why)| why).collect();
                (verdict(&run, 0), left_out)
            };
            assert_eq!(open(None), ((false, false), vec![]), "somebody can end it");
            let left = open(Some(lost(100, SINGLE_GROUP)));
            assert_eq!(left, ((true, false), vec![Lost::Left]), "nobody can");
            let right = open(Some(lost(100, RIGHT)));
            assert_eq!(right, ((true, false), vec![Lost::Right]), "as before");
        }
    }

    /// Behind the attempt's end the left range is not needed any more: the frozen range's leader has the time
    /// of its own clock, from the end on.
    // D-280
    #[test]
    fn a_freeze_whose_attempt_has_ended_is_late_whatever_the_left_range_lost() {
        let judged = |leader, free: Option<u64>| {
            let led = [Some((3, FOR_GOOD)), Some((leader, FOR_GOOD))];
            let freeze = (Some(0), Some(200), free.map(ms));
            let run = run_frozen(SLOW, EITHER, led, freeze, long_over());
            verdict(&with(run, [lost(100, SINGLE_GROUP)]), 0)
        };
        let (fast, slow) = (200 + within(), 200 + 4 * within());
        assert_eq!(judged(3, Some(fast)), (true, false), "just in time");
        assert_eq!(judged(3, Some(fast + 1)), (false, false), "too late");
        assert_eq!(judged(3, None), (false, false), "never let go");
        assert_eq!(judged(2, Some(slow)), (true, false), "a slow leader");
        assert_eq!(judged(2, Some(slow + 1)), (false, false), "too late");
        assert_eq!(judged(2, None), (false, false), "never let go");
    }

    /// When the left range has its majority again the time begins anew, by the clock of its leader. What was
    /// late before it lost it stays late.
    // D-280
    #[test]
    fn a_freeze_has_its_time_from_when_the_left_range_has_its_majority_again() {
        let judged = |drifts, gone, free: Option<u64>, ended| {
            let led = [Some((2, FOR_GOOD)), Some((3, FOR_GOOD))];
            let freeze = (Some(0), free, free.map(ms));
            let run = run_frozen(drifts, EITHER, led, freeze, ended);
            let again = [lost(gone, SINGLE_GROUP), back(3_000, SINGLE_GROUP)];
            verdict(&with(run, again), 0)
        };
        for (drifts, times) in [(TRUE_CLOCKS, 1), (SLOW, 4)] {
            let last = 3_000 + times * within();
            let of = |free, ended| judged(drifts, 100, free, ended);
            assert_eq!(
                of(Some(last), 3_000 + long_over()),
                (true, false),
                "just in time"
            );
            assert_eq!(
                of(Some(last + 1), 3_000 + long_over()),
                (false, false),
                "too late"
            );
            assert_eq!(of(None, last), (true, true), "it has time left");
            assert_eq!(of(None, last + 1), (false, false), "it never ends");
        }
        let before = |gone| judged(TRUE_CLOCKS, gone, Some(3_100), 3_000 + long_over());
        assert_eq!(before(within()), (true, false), "just in time");
        assert_eq!(before(within() + 1), (false, false), "late before the loss");
    }

    /// The run of a freeze that `leader` of the left range ends after 3 s, as the last fault heals at its
    /// begin, with `ops` as its history. Server 3 has a fast clock and could win either range. The merge
    /// gives the range back, or `merges`.
    fn run_written(leader: u64, merges: bool, ops: Vec<Op>) -> Report {
        let led = [Some((leader, FOR_GOOD)), Some((3, FOR_GOOD))];
        let over = (!merges).then_some(3_000);
        let freeze = (Some(0), over, over.map(ms));
        let mut run = run_frozen(SLOW, EITHER, led, freeze, 8_000);
        run.history.ops = ops;
        with(run, merges.then(|| merged(3_000, 7)))
    }

    /// How many of the three readings of the write bound find something: per key, per range from its first
    /// call and per range from the heal. The verdict without the ranges of the end agrees.
    fn late_in(run: &Report) -> usize {
        let late = run.late_writes_by_final_range().len();
        assert_eq!(run.liveness().is_err(), late > 0, "{late}");
        late
    }

    /// Nobody can take a write to a frozen key, whoever could win its range. So the 3 s of the freeze do not count
    /// for it, whichever leader ends them, and it has its two seconds from the thaw on. All three readings go by
    /// it, whether the range was let go or merged. That the freeze was too long under a leader with a fast clock
    /// is for its own bound to say.
    // D-280
    #[test]
    fn a_write_to_a_frozen_key_has_two_seconds_from_the_thaw_on() {
        for (leader, merges) in [(2, false), (2, true), (3, false), (3, true)] {
            let written = |ret| {
                let run = run_written(leader, merges, vec![put("r", 0, Some(ret))]);
                assert_eq!(verdict(&run, 0).0, leader == 2, "the bound on the freeze");
                late_in(&run)
            };
            assert_eq!(written(3_001), 0, "at once");
            assert_eq!(written(5_000), 0, "just in time");
            assert_eq!(written(5_001), 3, "too late");
        }
    }

    /// The two bounds side by side, with true clocks: the range is let go at `free` and its key `r` written at
    /// `ret`, or not at all. Beside it is `k`, which is never frozen and is written at `beside`. Whether the bound
    /// on the freeze holds, how many readings of the write bound find something, and whether the run goes on.
    fn side_by_side(
        free: Option<u64>,
        ret: Option<u64>,
        beside: Option<u64>,
        ended: u64,
    ) -> (bool, usize, bool) {
        let led = [Some((2, FOR_GOOD)); 2];
        let freeze = (Some(0), free, free.map(ms));
        let mut run = run_frozen(TRUE_CLOCKS, EITHER, led, freeze, ended);
        run.history.ops = vec![put("r", 0, ret), put("k", 1, beside)];
        let goes_on = run.waits(|run| {
            let mut late = run.late_writes_by_final_range();
            late.extend(late_thaws(run, ms(0)));
            late
        });
        (verdict(&run, 0).0, late_in(&run), goes_on)
    }

    /// A freeze has its own time after the last heal, the write behind it two seconds after the thaw, and a key
    /// beside it that is not frozen two seconds after the heal, as ever.
    // D-280
    #[test]
    fn a_freeze_the_write_behind_it_and_a_key_beside_it_have_a_bound_each() {
        let of = |free, ret, beside| side_by_side(Some(free), Some(ret), beside, 6_000);
        let early = Some(10);
        assert_eq!(of(2_200, 4_100, early), (true, 0, false), "1.9 s after it");
        assert_eq!(
            of(2_200, 4_300, early),
            (true, 3, false),
            "the write is late"
        );
        let late = within() + 40;
        assert_eq!(
            of(late, late + 1, early),
            (false, 0, false),
            "the freeze is"
        );
        assert_eq!(of(2_200, 4_100, Some(2_100)), (true, 3, false), "so is `k`");
        assert_eq!(of(2_200, 4_100, None), (true, 3, false), "`k` never comes");
    }

    /// The run goes on until both are judged: while the freeze lasts and has time left, and behind the thaw while
    /// the write has. It ends with the first of them that has none, and with a key that was never frozen.
    // D-280
    #[test]
    fn a_run_goes_on_until_the_freeze_and_the_write_behind_it_are_judged() {
        let goes_on = |free, beside, ended| side_by_side(free, None, beside, ended).2;
        let early = Some(10);
        assert!(goes_on(None, early, within()), "the freeze has time left");
        assert!(!goes_on(None, early, within() + 1), "it has none");
        assert!(
            goes_on(Some(2_200), early, 4_200),
            "the write has time left"
        );
        assert!(!goes_on(Some(2_200), early, 4_201), "it has none");
        assert!(goes_on(None, None, 2_000), "`k` has time left");
        assert!(!goes_on(None, None, 2_001), "it has none");
    }

    /// [`go_on`] with true clocks reads a run where a freeze outlasts the last heal, and copies the trace of no
    /// other (D-264). The freeze here never ends, so the run ends with the step that takes its time to an end.
    // D-280
    #[test]
    fn a_run_without_a_slow_clock_goes_on_for_a_freeze_and_for_nothing_else() {
        let run = || {
            let led = [Some((2, FOR_GOOD)); 2];
            run_frozen(TRUE_CLOCKS, EITHER, led, (Some(0), None, None), 0)
        };
        let under = |policy, drifts: [i64; 3], frozen, stopped| {
            let policy = Some(policy);
            let config = SimConfig {
                policy,
                ..SimConfig::new(0)
            };
            go_on(
                &mut Sim::new(config),
                &drifts,
                frozen,
                stopped,
                |_, _| {
                    assert!(frozen && !stopped, "nobody asks for this trace");
                    run()
                },
                |run| late_thaws(run, ms(0)),
                |sim, step| {
                    sim.run_for(step);
                    true
                },
            )
        };
        let goes_on = |frozen, stopped| under(Policy::Uniform, TRUE_CLOCKS, frozen, stopped);
        assert_eq!(goes_on(false, false), Duration::ZERO);
        assert_eq!(goes_on(true, true), Duration::ZERO, "a check stopped it");
        let steps = FREE_WITHIN.as_nanos().div_ceil(election_max().as_nanos());
        let steps = u32::try_from(steps).expect("few");
        assert_eq!(goes_on(true, false), election_max() * steps);
        // The bound on a freeze is asked under every policy, and that on a write under the uniform one alone.
        let other = Policy::Pct { depth: 2 };
        assert_eq!(
            under(other, TRUE_CLOCKS, true, false),
            election_max() * steps
        );
        assert_eq!(under(other, SLOW, false, false), Duration::ZERO);
    }

    /// What says whether a freeze outlasts the last heal reads the trace as it comes. Wherever the last look at it
    /// was, it says what [`attempts_of`] says of the whole.
    // D-280
    #[test]
    fn a_freeze_that_outlasts_the_last_heal_is_known_without_the_trace() {
        let of = |froze, free: Option<u64>| {
            let led = [Some((2, FOR_GOOD)); 2];
            let freeze = (froze, froze, free.map(ms));
            let run = run_frozen(TRUE_CLOCKS, EITHER, led, freeze, 3_000);
            // A replica that lags applies the freeze when the range is free again.
            let again =
                |record: &&TraceRecord| matches!(record.event, TraceEvent::RangeSubsumed { .. });
            let again = run.records.iter().find(again).cloned();
            let again = again.map(|record| TraceRecord {
                at: ms(2_900),
                ..record
            });
            let records = with(run, again).records;
            let said: BTreeSet<bool> = (0..=records.len())
                .map(|looked| {
                    let mut freezes = Freezes::default();
                    freezes.extend(&records[..looked]);
                    freezes.outlast(&records[freezes.read()..], ms(1_000))
                })
                .collect();
            assert_eq!(said.len(), 1, "{said:?}");
            said.contains(&true)
        };
        assert!(!of(None, None), "nothing was frozen");
        assert!(!of(Some(200), Some(1_000)), "over at the heal");
        assert!(of(Some(200), Some(1_001)), "over after it");
        assert!(of(Some(200), None), "never over");
        assert!(of(Some(1_500), Some(1_600)), "begun after it");
    }

    /// Each reason for going on has a limit of its own.
    // D-280
    #[test]
    fn a_run_that_went_on_for_a_freeze_counts_apart() {
        let limits = |why: GoesOnFor| [20, 1_000, 10_000].map(|seeds| why.at_most(seeds));
        assert_eq!(limits(GoesOnFor::ASlowClock), [2, 6, 42]);
        assert_eq!(limits(GoesOnFor::AFreeze), [1, 4, 31]);
        let went_on = |runs| (0..runs).map(|seed| (seed, election_max())).collect();
        few_went_on("a test", 1_000, GoesOnFor::AFreeze, &went_on(4));
        few_went_on("a test", 1_000, GoesOnFor::ASlowClock, &went_on(5));
        let over = || few_went_on("a test", 1_000, GoesOnFor::AFreeze, &went_on(5));
        assert!(std::panic::catch_unwind(over).is_err());
    }

    /// Nobody can take a write to a key that stays frozen because the left range lost its majority, so none
    /// is late, by any of the three readings, and the run does not go on for one. With the majority there it
    /// is, and the run goes on until the freeze's time is over. When the majority is there again the write still
    /// has its two seconds from the thaw on.
    // D-280
    #[test]
    fn a_write_to_a_key_that_nobody_can_let_go_is_not_late() {
        let of = |over: Option<u64>, ret, more: Vec<TraceRecord>| {
            let led = [Some((2, FOR_GOOD)), Some((3, FOR_GOOD))];
            let freeze = (Some(0), over, over.map(ms));
            let mut run = run_frozen(TRUE_CLOCKS, EITHER, led, freeze, 5_200);
            run.history.ops = vec![put("r", 0, ret)];
            let run = with(run, more);
            (late_in(&run), run.waits(Report::late_writes))
        };
        assert_eq!(of(None, None, vec![]), (3, true), "somebody can");
        let gone = || lost(100, SINGLE_GROUP);
        assert_eq!(of(None, None, vec![gone()]), (0, false), "nobody can");
        let again = || vec![gone(), back(2_000, SINGLE_GROUP)];
        assert_eq!(of(Some(3_000), Some(5_000), again()).0, 0, "just in time");
        assert_eq!(of(Some(3_000), Some(5_001), again()).0, 3, "too late");
        // Let go at 200 ms, it has two seconds from then on, for until then nobody could.
        let ended = |ret| of(Some(200), ret, vec![gone()]).0;
        assert_eq!((ended(Some(2_200)), ended(Some(2_201))), (0, 3));
        assert_eq!(ended(None), 3, "never written");
    }

    /// The left range's own key is not frozen, and server 3 could win that range, so a write to it has two
    /// seconds of true time. So has the range that the two are after the merge, from when on a client asked for
    /// that key: before that only the frozen one could have been written, and nothing counts.
    // D-280
    #[test]
    fn a_key_that_is_not_frozen_has_the_time_that_it_had() {
        let own = |merges, ret| late_in(&run_written(2, merges, vec![put("k", 0, Some(ret))]));
        for merges in [false, true] {
            assert_eq!(own(merges, 2_000), 0);
            assert_eq!(own(merges, 2_001), 3);
        }
        // Both keys were one range's when the run started.
        let both = |asked| {
            let own = put("k", asked, Some(3_001));
            let call = TraceEvent::ClientInvoke {
                client: own.process,
                seq: own.seq,
                op: own.op.clone(),
            };
            let [cut, _] = split(0, 2, SINGLE_GROUP, RIGHT);
            let run = run_written(2, true, vec![put("r", 0, Some(3_002)), own]);
            let mut run = with(run, [cut, record(ms(asked), 1, call)]);
            run.key_range = |_| SINGLE_GROUP;
            late_in(&run)
        };
        assert_eq!(both(1_001), 0, "just in time");
        assert_eq!(both(1_000), 3, "the key's reading, and both of the range");
    }
}
