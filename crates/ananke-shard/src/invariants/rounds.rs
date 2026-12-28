//! A round of a node sends each peer one frame for each of its flushes (SHARD.md §4, Q12).
//!
//! A node's messages to a peer leave in one frame, whatever number of ranges has something to
//! say. That keeps the frames that a node sends from growing with the ranges that it holds, and
//! it is what Phase 3 builds in place of coalesced heartbeats. A round flushes once before its
//! sync and once more as each of its persists resolves (Q41). So a round with `p` persists makes
//! at most `1 + p` frames for a peer, and one without makes at most one.
//!
//! The fold reads the rounds that a node traces, and only a node that is configured to traces them
//! (D-274). In a run without them it says nothing.

use ananke_env::TraceEvent;
use ananke_env::sim::TraceRecord;

/// The fold on the frames of a round.
// D-274
#[derive(Clone, Debug, Default)]
pub struct Rounds {
    judged: u64,
    violation: Option<String>,
}

impl Rounds {
    /// Folds the next record, retaining the earliest violation.
    pub fn push(&mut self, record: &TraceRecord) {
        let TraceEvent::NodeRound {
            server,
            persists,
            frames,
        } = &record.event
        else {
            return;
        };
        self.judged += 1;
        let most = 1 + persists;
        let over = frames.iter().find(|(_, count)| *count > most);
        if let Some((to, count)) = over {
            self.violation.get_or_insert_with(|| {
                format!(
                    "a round of node {server} with {persists} persists made {count} frames for \
                     node {to}, over the {most} that its flushes allow, at {:?}",
                    record.at
                )
            });
        }
    }

    /// How many rounds it has judged.
    #[must_use]
    pub const fn judged(&self) -> u64 {
        self.judged
    }

    /// # Errors
    ///
    /// The first round that made more frames for a peer than it had flushes.
    pub fn verdict(&self) -> Result<(), String> {
        self.violation.clone().map_or(Ok(()), Err)
    }
}

#[cfg(test)]
mod tests {
    use ananke_env::Instant;

    use super::*;

    /// The verdict on these rounds of node 1, each its persists and its frames by peer.
    fn verdict(rounds: &[(u64, &[(u64, u64)])]) -> Result<(), String> {
        let mut fold = Rounds::default();
        for (at, (persists, frames)) in (1..).zip(rounds) {
            fold.push(&TraceRecord {
                at: Instant::from_nanos(at),
                decided: Instant::from_nanos(at),
                node: None,
                event: TraceEvent::NodeRound {
                    server: 1,
                    persists: *persists,
                    frames: frames.to_vec(),
                },
            });
        }
        assert_eq!(fold.judged(), rounds.len() as u64);
        fold.verdict()
    }

    /// A round makes one frame for a peer, and one more for each persist. The peers are asked one
    /// by one, since a round may have a frame for each of them.
    #[test]
    fn a_round_has_a_frame_for_a_peer_for_each_of_its_flushes() {
        assert_eq!(
            verdict(&[(0, &[(2, 1), (3, 1)]), (2, &[(2, 3)]), (1, &[])]),
            Ok(())
        );
        let two = verdict(&[(0, &[(2, 1), (3, 2)])]).expect_err("two frames of one flush");
        assert!(
            two.contains("made 2 frames for node 3, over the 1"),
            "{two}"
        );
        let four = verdict(&[(2, &[(2, 4)]), (0, &[(3, 9)])]).expect_err("four of three");
        assert!(
            four.contains("made 4 frames for node 2, over the 3"),
            "the first is kept: {four}"
        );
    }
}
