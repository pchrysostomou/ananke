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
//! the fastest clock among the servers that could win the range just then. Where one of them
//! has no slow clock that is true time, and the bound is the 2 s that it always was. Where all
//! of them have one, ten of their timeouts are up to 8 s.
//!
//! A run that ends 2.2 s after the heal cannot say what happens at 5 s. So the driver goes on
//! (`go_on`) while such a range has time left. That asks the same question later. It is no
//! excuse: a range that has no write when its time is over fails as before.
// D-NNN

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use ananke_env::Instant;
use ananke_env::sim::{Sim, TraceRecord};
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

/// `range` and every range that `splits` cut from it, in the order in which they were taken.
pub(super) fn cut_from(splits: &[(u64, u64, Bytes, Instant)], range: u64) -> BTreeSet<u64> {
    let mut cut = BTreeSet::from([range]);
    for (parent, right, _, _) in splits {
        if cut.contains(parent) {
            cut.insert(*right);
        }
    }
    cut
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
        records: Vec<TraceRecord>,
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
    /// fastest among the servers that could win one of them just then, and true time where that
    /// one is not slow or nobody could win.
    fn counted(&self, of: &BTreeSet<u64>, from: Instant, to: Instant) -> Duration {
        let clocks = &self.schedule.drifts;
        if !clocks.iter().copied().any(is_slow) {
            return to.duration_since(from);
        }
        let clock = |server: u64| {
            let place = usize::try_from(server - 1).expect("small");
            clocks.get(place).copied().unwrap_or(0)
        };
        let start = self.records.partition_point(|record| record.at <= from);
        let mut logs = Logs::new();
        Self::follow_logs(&mut logs, &self.records[..start], of);
        let mut electorates = Self::electorates_in(&self.records[..start], Unheld::Counts);
        // How many parts per million of true time count.
        let rate = |electorates: &BTreeMap<u64, Electorate>, logs: &Logs| {
            let fastest = of
                .iter()
                .filter_map(|range| Some((*range, electorates.get(range)?)))
                .flat_map(|(range, electorate)| {
                    electorate.winners(|server| {
                        let log = logs.get(&(range, server));
                        log.and_then(end_of).unwrap_or_default()
                    })
                })
                .map(clock)
                .max();
            let slow = fastest.filter(|ppm| is_slow(*ppm)).unwrap_or(0);
            u128::try_from(1_000_000 + slow).expect("a clock goes forward")
        };
        let mut counted = 0;
        let mut at = from;
        let mut now = rate(&electorates, &logs);
        for (i, record) in self.records.iter().enumerate().skip(start) {
            if record.at > to {
                break;
            }
            let votes = (of.iter()).any(|range| says_who_votes(&record.event, *range));
            if !votes && !range_of(&record.event).is_some_and(|range| of.contains(&range)) {
                continue;
            }
            if votes {
                electorates = Self::electorates_in(&self.records[..=i], Unheld::Counts);
            }
            Self::follow_logs(&mut logs, std::slice::from_ref(record), of);
            counted += record.at.duration_since(at).as_nanos() * now;
            at = record.at;
            now = rate(&electorates, &logs);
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

/// What a run has left where it ends.
pub(crate) struct AtTheEnd {
    pub(crate) records: Vec<TraceRecord>,
    pub(crate) history: History,
    /// How much longer than its settling time it went on.
    pub(crate) went_on: Duration,
}

/// Ends a run whose settling time is over, and takes its trace and its clients' history. It first
/// goes on, in steps of a maximum election timeout, for as long as a write is late of a range that
/// only a server with a slow clock can win and that range has time left (`Report::waits`).
/// `drifts` are the servers' clocks, `stopped` says whether a check has stopped the run, `so_far`
/// makes a report of the trace, `late` is the reading that the run's check asks, and `advance`
/// moves the run on and says whether it still goes.
///
/// A run without a slow clock ends where it did, and so does one of which liveness is not asked.
/// Nothing is read of either but what its report keeps.
pub(crate) fn go_on(
    sim: &mut Sim,
    drifts: &[i64],
    stopped: bool,
    so_far: impl FnOnce(&Sim, Vec<TraceRecord>) -> Report,
    late: fn(&Report) -> Vec<Late>,
    mut advance: impl FnMut(&mut Sim, Duration) -> bool,
) -> AtTheEnd {
    let records = sim.trace();
    let slow = drifts.iter().copied().any(is_slow);
    if stopped || !slow || sim.policy() != Policy::Uniform {
        return AtTheEnd {
            history: History::from_trace(&records),
            records,
            went_on: Duration::ZERO,
        };
    }
    let from = sim.now();
    let mut report = so_far(sim, records);
    let mut goes = true;
    while goes && report.waits(late) {
        goes = advance(sim, election_max());
        let more = sim.trace_from(report.records.len());
        report.records.extend(more);
        report.history = History::from_trace(&report.records);
        report.ended = sim.now();
    }
    AtTheEnd {
        records: report.records,
        history: report.history,
        went_on: report.ended.duration_since(from),
    }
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
    //! 0. Server 1's store is refused, so servers 2 and 3 need each other's vote.

    use super::*;
    use ananke_env::sim::SimConfig;
    use ananke_env::{ClientOp, ClientResult, NodeId, TraceEvent};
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

    /// [`run`], with a replica of each of `ranges` on each server.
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
            ..Report::so_far(&sim, records, ms(0), |_| SINGLE_GROUP)
        }
    }

    /// Server 2 runs at a quarter of the true rate, and the others are fast.
    const SLOW: [i64; 3] = [300_000, -750_000, 300_000];
    /// The same clocks with a moderate error, the largest that is drawn.
    const MODERATE: [i64; 3] = [100_000, -100_000, 100_000];
    /// Server 2's log is the longer one, so it alone can win.
    const ONLY_SERVER_2: [u64; 2] = [8, 5];

    fn waits(run: &Report) -> bool {
        run.waits(Report::late_writes)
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
        caught_up
            .records
            .extend((6..=8).map(|i| append(ms(1000), 3, SINGLE_GROUP, i)));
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
