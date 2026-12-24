//! Never committed: servers whose process stands still and whose disk is slow, at times that a
//! stream of its own draws, in any scenario that runs while [`SERVERS`] is not 0.
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use moirae_sched::{Pcg32, stream};

use crate::{Instant, NodeId, TraceEvent};

/// The first so many nodes are late now and then.
pub static SERVERS: AtomicU64 = AtomicU64::new(0);
/// The longest that a process stands still, in milliseconds.
pub static LONGEST: AtomicU64 = AtomicU64::new(130);
/// The longest time from one such event to the next, in milliseconds.
pub static GAP: AtomicU64 = AtomicU64::new(700);

enum What {
    Pause,
    Resume(NodeId),
    Slow,
    Fast(NodeId),
}

pub(super) struct Chaos {
    dice: Pcg32,
    plan: BTreeMap<(Instant, u64), What>,
    seq: u64,
}

fn read(what: &AtomicU64) -> u64 {
    what.load(Ordering::Relaxed)
}

impl Chaos {
    pub(super) fn of(seed: u64) -> Option<Self> {
        if read(&SERVERS) == 0 {
            return None;
        }
        let mut chaos = Self {
            dice: stream(seed, "chaos"),
            plan: BTreeMap::new(),
            seq: 0,
        };
        let first = Instant::ZERO + Duration::from_secs(1);
        chaos.at(first, What::Pause);
        chaos.at(first, What::Slow);
        Some(chaos)
    }

    fn at(&mut self, at: Instant, what: What) {
        self.seq += 1;
        self.plan.insert((at, self.seq), what);
    }

    fn gap(&mut self) -> Duration {
        Duration::from_micros(50_000 + self.dice.below(read(&GAP) * 1000))
    }

    fn server(&mut self) -> NodeId {
        let one = self.dice.below(read(&SERVERS)) + 1;
        NodeId::new(u32::try_from(one).expect("small"))
    }

    pub(super) fn next(&self) -> Option<Instant> {
        self.plan.keys().next().map(|(at, _)| *at)
    }
}

impl super::state::State {
    pub(super) fn chaos_due(&mut self) {
        let Some(mut chaos) = self.chaos.take() else {
            return;
        };
        while chaos.next().is_some_and(|at| at <= self.now) {
            let (_, what) = chaos.plan.pop_first().expect("there is one");
            let now = self.now;
            match what {
                What::Pause => {
                    let node = chaos.server();
                    let long = 10_000 + chaos.dice.below((read(&LONGEST) - 10) * 1000);
                    if self.nodes.contains_key(&node) && self.pause(node) {
                        self.record(Some(node), TraceEvent::NodePaused { node });
                        chaos.at(now + Duration::from_micros(long), What::Resume(node));
                    }
                    let gap = chaos.gap();
                    chaos.at(now + gap, What::Pause);
                }
                What::Resume(node) => {
                    if self.resume(node) {
                        self.record(Some(node), TraceEvent::NodeResumed { node });
                    }
                }
                What::Slow => {
                    let node = chaos.server();
                    let long = Duration::from_micros(20_000 + chaos.dice.below(80_000));
                    self.node_fs(node).delay = Some((long, long));
                    let ends = Duration::from_micros(chaos.dice.below(30_000));
                    chaos.at(now + ends, What::Fast(node));
                    let gap = chaos.gap() + chaos.gap() + chaos.gap();
                    chaos.at(now + gap, What::Slow);
                }
                What::Fast(node) => self.node_fs(node).delay = None,
            }
        }
        self.chaos = Some(chaos);
    }
}
