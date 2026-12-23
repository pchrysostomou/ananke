//! Private to a review's trial, never merged: the `meta` task alone, asked what the entries of
//! D-209 and D-210 say of it.

use super::*;

/// A well mixed number for three others.
fn mix(seed: u64, a: u64, b: u64) -> u64 {
    let mut x = seed
        .wrapping_mul(0x9E37_79B9_7F4A_7C15)
        .wrapping_add(a.wrapping_mul(0xBF58_476D_1CE4_E5B9))
        .wrapping_add(b.wrapping_mul(0x94D0_49BB_1331_11EB));
    for _ in 0..3 {
        x ^= x >> 30;
        x = x.wrapping_mul(0xBF58_476D_1CE4_E5B9);
        x ^= x >> 27;
        x = x.wrapping_mul(0x94D0_49BB_1331_11EB);
        x ^= x >> 31;
    }
    x
}

fn names(leader: Option<u64>) -> Reply {
    Reply::NotLeader {
        leader: leader.map(ServerId),
    }
}

/// The link from the leader to the asker is cut, and the one from the asker to the leader is
/// not: the leader's answers are lost. A voter that is not the asker names the leader. The asker,
/// where it is a voter, names nobody. How often is the leader asked?
#[test]
fn rev2_how_often_a_copy_arrives_in_a_one_way_cut() {
    const PERIODS: u64 = 60;
    for refill in [true, false] {
        for leader in 1..=3u64 {
            for asker in (0..=3u64).filter(|asker| *asker != leader) {
                for slow in (0..=3u64).filter(|slow| *slow != leader && (*slow == 0 || *slow != asker)) {
                    let says: Says = Arc::new(move |server, _| {
                        if server == leader {
                            return None;
                        }
                        let after = if server == slow { 150 } else { 2 };
                        Some((after, names((server != asker).then_some(leader))))
                    });
                    let first = if refill { Does::Refill } else { update(5) };
                    let (asked, _) = meta_task_among(&[], PERIODS * 100, vec![(0, first)], says);
                    let targets: Vec<u64> = asked.iter().map(|(_, to, _)| *to).collect();
                    let reached = targets.iter().filter(|to| **to == leader).count();
                    println!(
                        "REV2 cut {}: leader {leader}, asker {}, slow voter {}: the leader is asked \
                         in {reached} of {} periods; first {:?}",
                        if refill { "refill" } else { "update" },
                        if asker == 0 { "no voter".to_owned() } else { format!("voter {asker}") },
                        if slow == 0 { "none".to_owned() } else { slow.to_string() },
                        targets.len(),
                        &targets[..16],
                    );
                }
            }
        }
    }
}

/// An answer that takes longer than a period and is not lost: how many copies reach the leader
/// after its entry applied, before the first answer is heard?
#[test]
fn rev2_a_slow_answer_that_is_not_lost() {
    for leader in 1..=3u64 {
        for after in [90u64, 150, 250, 350, 550] {
            let says: Says = Arc::new(move |server, _| {
                Some(if server == leader {
                    (after, Reply::Outcome(Outcome::Done))
                } else {
                    (2, names(Some(leader)))
                })
            });
            let (asked, _) = meta_task_among(&[], 3_000, vec![(0, update(5))], says);
            let reached: Vec<u64> = asked
                .iter()
                .filter(|(_, to, _)| *to == leader)
                .map(|(at, _, _)| *at)
                .collect();
            println!(
                "REV2 slow answer: leader {leader} answers after {after} ms: {} requests reach it, at {reached:?}",
                reached.len()
            );
        }
    }
}

/// Networks drawn at random. Before `from` anything is answered: nothing, nobody, or any name.
/// From then on one server leads for good, and each of the others keeps to one belief. Every
/// answer's delay is drawn anew, up to three periods and a half, and one answer in five is lost.
/// More updates are handed over at random times. The first request must reach the leader.
///
/// Also: no request is sent twice within a period but for the first send, which can come just
/// before a tick.
#[test]
fn rev2_random_networks_reach_the_leader_and_never_storm() {
    const RUNS: u64 = 60_000;
    const THROUGH: u64 = 3_500;
    let mut latest = (0, 0);
    let (mut never, mut most) = (Vec::new(), 0);
    let mut over: [u64; 5] = [0; 5];
    for run in 0..RUNS {
        let leader = 1 + mix(run, 1, 1) % 3;
        let from = mix(run, 1, 2) % 900;
        let refill = mix(run, 1, 3) % 2 == 0;
        let believes = move |server: u64| mix(run, 2, server) % 4;
        let third = move |server: u64| 6 - leader - server;
        let says: Says = Arc::new(move |server, at| {
            let draw = mix(run, 100 + server, at);
            let after = 1 + draw % 350;
            if (draw >> 20) % 5 == 0 {
                return None;
            }
            let reply = if at < from {
                match (draw >> 32) % 6 {
                    0 => return None,
                    1 | 2 => names(None),
                    named => names(Some(named - 2)),
                }
            } else if server == leader {
                Reply::Outcome(Outcome::Done)
            } else {
                match believes(server) {
                    0 => return None,
                    1 => names(None),
                    2 => names(Some(leader)),
                    // Two that name each other are left out, as in the branch's own grid.
                    _ if believes(third(server)) == 3 && server < third(server) => names(None),
                    _ => names(Some(third(server))),
                }
            };
            Some((after, reply))
        });
        let mut script = vec![(0, if refill { Does::Refill } else { update(5) })];
        if !refill {
            let mut at = 0;
            for n in 0.. {
                at += 1 + mix(run, 3, n) % 180;
                if at >= THROUGH {
                    break;
                }
                script.push((at, update(6 + n % 3)));
            }
        }
        let (asked, _) = meta_task_among(&[], THROUGH, script, says);
        let first = asked
            .iter()
            .find(|(at, to, seq)| *at >= from && (*to, *seq) == (leader, 2))
            .map(|(at, _, _)| *at - from);
        match first {
            Some(after) => {
                latest = latest.max((after, run));
                over[usize::try_from((after / 200).min(4)).expect("small")] += 1;
            }
            // The first request can have been answered before it reached the leader's office,
            // but only a leader answers with an outcome here, so it has not.
            None => never.push(run),
        }
        let mut by_seq: BTreeMap<u64, Vec<u64>> = BTreeMap::new();
        for (at, _, seq) in &asked {
            by_seq.entry(*seq).or_default().push(*at);
        }
        for (seq, times) in &by_seq {
            for (place, pair) in times.windows(2).enumerate() {
                assert!(
                    place == 0 || pair[1] - pair[0] >= 99,
                    "run {run}: request {seq} is sent at {times:?}"
                );
            }
        }
        most = most.max(asked.len());
    }
    println!(
        "REV2 random: {RUNS} runs, {} in which the first request never reaches the leader {:?}; \
         else it does {} ms after it took office at the latest, in run {}; by 200 ms: {over:?}; \
         at most {most} requests in {THROUGH} ms",
        never.len(),
        &never[..never.len().min(5)],
        latest.0,
        latest.1,
    );
    assert!(never.is_empty());
}

/// Both errands are outstanding together, and each keeps its own tick: the refill's come a period
/// after the refill, and the update's a period after the update.
#[test]
fn rev2_two_errands_outstanding_together_tick_apart() {
    let script = vec![(0, Does::Refill), (40, update(5))];
    assert_eq!(
        meta_task(&[], 340, script).0,
        [
            (1, 1, 2),
            (41, 1, 3),
            (101, 2, 2),
            (141, 2, 3),
            (201, 3, 2),
            (241, 3, 3),
            (301, 1, 2)
        ]
    );
}
