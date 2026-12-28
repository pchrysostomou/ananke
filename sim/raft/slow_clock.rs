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
//! A run that ends 2.2 s after the heal cannot say what happens at 5 s. So the driver goes on
//! (`go_on`) while such a range has time left. That asks the same question later. It is no
//! excuse: a range that has no write when its time is over fails as before.
// D-268

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use ananke_env::Instant;
use ananke_env::sim::{Sim, Trace, TraceRecord};
use ananke_raft::core::{Variant, Variants};
use bytes::Bytes;
use moirae_sched::Policy;

use super::{
    ClientStats, Electorate, LIVENESS_TIMEOUTS, Logs, Report, Run, Unheld, election_max, end_of,
    range_of, says_who_votes,
};
use crate::lin::History;

/// From how many parts per million behind true time a clock is slow. `draw_clocks` draws a
/// server at 650,000 to 750,000, or at 100,000 at most. At 100,000 the 2 s are still nine
/// timeouts, so the bound stays true time there.
pub const SLOW_CLOCK_PPM: i64 = 500_000;

/// Whether a clock whose rate is wrong by `ppm` parts per million is slow.
#[must_use]
pub fn is_slow(ppm: i64) -> bool {
    ppm <= -SLOW_CLOCK_PPM
}

/// What a reading of the write bound finds against a run.
pub(crate) struct Late {
    /// The ranges of which any one could have completed the write.
    pub(super) of: BTreeSet<u64>,
    /// What the check says.
    pub(super) why: String,
}

/// The verdict of a reading that found `late`: the first of it.
pub(super) fn first_of(late: Vec<Late>) -> Result<(), String> {
    late.into_iter().next().map_or(Ok(()), |late| Err(late.why))
}

/// Whether a step of `Report::splits_taken` is a merge and no split. A merge takes every key of the
/// range that ends, so it names no first one.
// D-NNN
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
}

impl Moment {
    /// The moment after `records`, for questions about `ranges`.
    fn after(records: &[TraceRecord], ranges: &BTreeSet<u64>) -> Self {
        let mut logs = Logs::new();
        Report::follow_logs(&mut logs, records, ranges);
        Self {
            held: Report::electorates_in(records, Unheld::DoesNot),
            with_unheld: Report::electorates_in(records, Unheld::Counts),
            logs,
        }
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

    /// Whether the time from `from` to `to` is within the write bound for a write that any of
    /// the ranges `of` could complete.
    pub(super) fn in_time(&self, of: &BTreeSet<u64>, from: Instant, to: Instant) -> bool {
        let bound = election_max() * LIVENESS_TIMEOUTS;
        to.duration_since(from) <= bound || self.counted(of, from, to) <= bound
    }

    /// The time from `from` to `to` by the clock that the ranges `of` need: at each moment the
    /// fastest among the servers that could bring one of them to complete a write just then
    /// ([`Moment::servers_for_a_write`]), and true time where that one is not slow or there is none.
    fn counted(&self, of: &BTreeSet<u64>, from: Instant, to: Instant) -> Duration {
        let clocks = &self.schedule.drifts;
        if !clocks.iter().copied().any(is_slow) {
            return to.duration_since(from);
        }
        let clock = |server: u64| {
            let place = usize::try_from(server - 1).expect("small");
            clocks.get(place).copied().unwrap_or(0)
        };
        let splits = self.splits_taken();
        let lines: Vec<Vec<u64>> = of.iter().map(|range| line_of(&splits, *range)).collect();
        let read: BTreeSet<u64> = lines.iter().flatten().copied().collect();
        let start = self.records.partition_point(|record| record.at <= from);
        let mut moment = Moment::after(&self.records[..start], &read);
        // How many parts per million of true time count.
        let rate = |moment: &Moment| {
            let servers = (lines.iter()).flat_map(|line| moment.servers_for_a_write(line));
            let fastest = servers.map(clock).max();
            let slow = fastest.filter(|ppm| is_slow(*ppm)).unwrap_or(0);
            u128::try_from(1_000_000 + slow).expect("a clock goes forward")
        };
        let mut counted = 0;
        let mut at = from;
        let mut now = rate(&moment);
        for (i, record) in self.records.iter().enumerate().skip(start) {
            if record.at > to {
                break;
            }
            let votes = (read.iter()).any(|range| says_who_votes(&record.event, *range));
            if votes {
                moment = Moment::after(&self.records[..=i], &read);
            } else if range_of(&record.event).is_some_and(|range| read.contains(&range)) {
                Self::follow_logs(&mut moment.logs, std::slice::from_ref(record), &read);
            } else {
                continue;
            }
            counted += record.at.duration_since(at).as_nanos() * now;
            at = record.at;
            now = rate(&moment);
        }
        counted += to.duration_since(at).as_nanos() * now;
        Duration::from_nanos(u64::try_from(counted / 1_000_000).expect("a run is short"))
    }

    /// How long after the last heal the first write to `key` completed, if one did.
    #[must_use]
    pub fn time_to_write_after_heal_of(&self, key: &[u8]) -> Option<Duration> {
        self.post_heal_writes()
            .filter(|op| op.op.key().as_ref() == key)
            .filter_map(|op| Some(op.ret?.duration_since(self.last_heal)))
            .min()
    }

    /// The slowest write to `key` after the last heal that `of`, the range that serves it, did
    /// not complete in time, if there is one.
    pub(super) fn slowest_over_the_bound(
        &self,
        key: &Bytes,
        of: &BTreeSet<u64>,
    ) -> Option<Duration> {
        self.post_heal_writes()
            .filter(|op| op.op.key() == key)
            .filter_map(|op| Some((op.call.max(self.last_heal), op.ret?)))
            .filter(|(from, ret)| !self.in_time(of, *from, *ret))
            .map(|(from, ret)| ret.duration_since(from))
            .max()
    }

    /// Whether the run has to go on: `late`, a reading of the write bound, finds something, and
    /// each range of which it does has time left by the clock that it needs. Something that is
    /// found of a range without any is final, and the run ends with it.
    fn waits(&self, late: fn(&Self) -> Vec<Late>) -> bool {
        let bound = election_max() * LIVENESS_TIMEOUTS;
        let late = late(self);
        let open = |late: &Late| self.counted(&late.of, self.last_heal, self.ended) <= bound;
        !late.is_empty() && late.iter().all(open)
    }
}

/// Goes on with a run whose settling time is over, in steps of a maximum election timeout, for as
/// long as a write is late of a range that only a server with a slow clock can win and that range
/// has time left (`Report::waits`). It says how much longer than its settling time the run went on.
/// `drifts` are the servers' clocks, `stopped` says whether a check has stopped the run, `so_far`
/// makes a report of the trace, `late` is the reading that the run's check asks, and `advance`
/// moves the run on and says whether it still goes.
///
/// A run without a slow clock ends where it did, and so does one of which liveness is not asked.
/// Neither is read here, so its trace is not copied (D-264).
pub(crate) fn go_on(
    sim: &mut Sim,
    drifts: &[i64],
    stopped: bool,
    so_far: impl FnOnce(&Sim, Trace) -> Report,
    late: fn(&Report) -> Vec<Late>,
    mut advance: impl FnMut(&mut Sim, Duration) -> bool,
) -> Duration {
    let slow = drifts.iter().copied().any(is_slow);
    if stopped || !slow || sim.policy() != Policy::Uniform {
        return Duration::ZERO;
    }
    let from = sim.now();
    let mut report = so_far(sim, sim.trace().into());
    let mut goes = true;
    while goes && report.waits(late) {
        goes = advance(sim, election_max());
        let more = sim.trace_from(report.records.len());
        report.records = report.records.with(|records| records.extend(more));
        report.history = History::from_trace(&report.records);
        report.ended = sim.now();
    }
    report.ended.duration_since(from)
}

/// Prints the runs of `scenario`'s sweep over `seeds` seeds that went on ([`Report::went_on`]) and
/// asserts that they are few: a slow clock that nobody can do without is rare.
///
/// # Panics
///
/// Where more than two and one in 250 seeds did. Of seeds 0 to 999 none did in the one-group sweep,
/// the node's and the sharded one, and one did on the sharded sweep's plain schedule (577).
pub fn few_went_on(scenario: &str, seeds: u64, went_on: &BTreeMap<u64, Duration>) {
    let count = went_on.len() as u64;
    println!(
        "{scenario}: runs that went on for a range that only a slow clock can win: {count} of \
         {seeds} seeds, as seed and time: {went_on:?}"
    );
    assert!(
        count <= 2 + seeds / 250,
        "{scenario}: {count} of {seeds} runs went on for a slow clock"
    );
}

#[cfg(test)]
mod tests {
    //! The rule on runs written by hand: one group of three servers whose last fault healed at
    //! 0. Server 1's store is refused, so servers 2 and 3 need each other's vote. Some runs split
    //! a range off it, and one splits another range off that one.

    use super::*;
    use ananke_env::sim::SimConfig;
    use ananke_env::{ClientOp, ClientResult, NodeId, RangeCause, RecoveredAs, TraceEvent};
    use ananke_raft::apply::user_key;
    use ananke_raft::node::SINGLE_GROUP;

    use crate::lin::Op;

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
        let merged = TraceEvent::RangeMerged {
            range: SINGLE_GROUP,
            right: RIGHT,
            begun: 9,
            index: 10,
            right_index: 4,
            right_generation: 1,
            right_applied: 4,
        };
        let halves = [(1, 4), (2, rights[0]), (3, rights[1])]
            .into_iter()
            .flat_map(on);
        with(
            run(SLOW, logs, vec![put("r", 0, Some(ret))], 8000),
            halves.chain([record(ms(0), 2, merged)]),
        )
    }

    /// How many microseconds of the time from the heal to `to` count for a write to `range`.
    fn counted(run: &Report, range: u64, to: u64) -> u128 {
        (run.counted(&BTreeSet::from([range]), ms(0), ms(to))).as_micros()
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
    // D-NNN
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
        let both = BTreeSet::from([SINGLE_GROUP, RIGHT]);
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
}
