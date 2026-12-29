//! Check 26 in its plain form: one walk through the whole run for each split, which knows from the
//! first record on what the split is. The fold learns that on its way.

use super::verdict::{What, Wrong};
use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, RangeCause, TraceEvent};

struct Split {
    parent: u64,
    right: u64,
    index: u64,
    term: u64,
    voters: Vec<u64>,
    floor: u64,
    /// The place of the record that names the voters.
    known: usize,
}

#[derive(Clone, Default)]
struct Voter {
    /// It has the split's entry in its log and has not applied it.
    waits: bool,
    applied: u64,
    copy: bool,
    /// It lost a store with the entry or the right half in it, and has had nothing since.
    lost: bool,
    /// It has started again and has not said what it holds.
    starting: bool,
}

fn splits(records: &[TraceRecord]) -> Vec<Split> {
    let mut found: Vec<Split> = Vec::new();
    for (known, record) in records.iter().enumerate() {
        let TraceEvent::RangeCreated {
            range: right,
            cause: RangeCause::Split,
            voters,
            floor_index: floor,
            ..
        } = &record.event
        else {
            continue;
        };
        if found.iter().any(|split| split.right == *right) {
            continue;
        }
        let mut before = records[..known].iter().enumerate();
        let made = before.find_map(|(nth, record)| match record.event {
            TraceEvent::RangeSplit {
                range,
                right: of,
                index,
                ..
            } if of == *right => Some((nth, range, index)),
            _ => None,
        });
        let Some((nth, parent, index)) = made else {
            continue;
        };
        let applied = records.iter().find_map(|record| match record.event {
            TraceEvent::RaftApply {
                range,
                index: at,
                entry_term,
                ..
            } if (range, at) == (parent, index) => Some(entry_term),
            _ => None,
        });
        // A node traces the apply of a split's entry some milliseconds after the split. Where it
        // crashed in between and nobody else applied the entry, the term stands in its log alone.
        let node = records[nth].node.map(|node| u64::from(node.get()));
        let mut log = records[..nth].iter().rev();
        let term = applied.or_else(|| {
            log.find_map(|record| match record.event {
                TraceEvent::RaftAppend {
                    server,
                    range,
                    index: at,
                    entry_term,
                    ..
                } if (Some(server), range, at) == (node, parent, index) => Some(entry_term),
                _ => None,
            })
        });
        found.push(Split {
            parent,
            right: *right,
            index,
            term: term.unwrap_or_default(),
            voters: voters.clone(),
            floor: *floor,
            known,
        });
    }
    found
}

/// Whether `event` shows that the right half has committed an entry of its own.
fn commits(split: &Split, event: &TraceEvent) -> bool {
    let (range, index) = match event {
        TraceEvent::RaftCommit { range, index, .. }
        | TraceEvent::RaftApply { range, index, .. }
        | TraceEvent::RangeSplit { range, index, .. }
        | TraceEvent::RaftSnapshot {
            range,
            last_index: index,
            ..
        }
        | TraceEvent::RaftRecovered {
            range,
            applied: index,
            ..
        } => (*range, *index),
        _ => return false,
    };
    range == split.right && index > split.floor
}

fn few(split: &Split, voters: &[Voter]) -> Option<What> {
    let those = |is: fn(&Voter) -> bool| -> Vec<u64> {
        let with = split.voters.iter().zip(voters);
        with.filter(|(_, voter)| is(voter))
            .map(|(id, _)| *id)
            .collect()
    };
    let having = those(|voter| voter.waits || voter.copy);
    let lost = those(|voter| voter.lost && !voter.waits && !voter.copy);
    let needed = split.voters.len() / 2 + 1;
    (having.len() + lost.len() < needed).then(|| What::Few {
        having,
        lost,
        voters: split.voters.clone(),
    })
}

fn of_one(records: &[TraceRecord], split: &Split, all: &mut Vec<Wrong>) {
    let wrong = |at: Instant, what: What| Wrong {
        at,
        right: split.right,
        parent: split.parent,
        index: split.index,
        what,
    };
    let mut voters = vec![Voter::default(); split.voters.len()];
    let place = |id: u64| split.voters.iter().position(|one| *one == id);
    let (mut now, mut was_few) = (None, false);
    let mut judge = |at: Option<Instant>, voters: &mut [Voter], all: &mut Vec<Wrong>| {
        let Some(at) = at.filter(|_| voters.iter().all(|voter| !voter.starting)) else {
            return;
        };
        let what = few(split, voters);
        for voter in voters.iter_mut().filter(|one| one.waits || one.copy) {
            voter.lost = false;
        }
        if let (Some(what), false) = (&what, was_few) {
            all.push(wrong(at, what.clone()));
        }
        was_few = what.is_some();
    };
    for (nth, record) in records.iter().enumerate() {
        if nth > split.known && now != Some(record.at) {
            judge(now, &mut voters, all);
        }
        now = Some(record.at);
        if commits(split, &record.event) {
            if nth < split.known {
                all.retain(|one| one.right != split.right);
            }
            return;
        }
        let node = record.node.and_then(|node| place(u64::from(node.get())));
        match &record.event {
            TraceEvent::RaftAppend {
                server,
                range,
                index,
                entry_term,
                ..
            } if (*range, *index) == (split.parent, split.index) => {
                let Some(voter) = place(*server).map(|at| &mut voters[at]) else {
                    continue;
                };
                voter.waits = voter.applied < split.index && *entry_term == split.term;
            }
            TraceEvent::RaftTruncate {
                server,
                range,
                from_index,
            } if *range == split.parent && *from_index <= split.index => {
                if let Some(at) = place(*server) {
                    voters[at].waits = false;
                }
            }
            TraceEvent::RaftApply {
                server,
                range,
                index,
                ..
            } if *range == split.parent => {
                if let Some(at) = place(*server) {
                    voters[at].applied = *index;
                    voters[at].waits &= *index < split.index;
                }
            }
            TraceEvent::RaftSnapshot {
                server,
                range,
                last_index,
                taken: false,
                ..
            } if *range == split.parent => {
                let Some(at) = place(*server) else { continue };
                if voters[at].waits && *last_index >= split.index {
                    let (node, through) = (*server, *last_index);
                    all.push(wrong(record.at, What::Installed { node, through }));
                }
                voters[at].waits &= *last_index < split.index;
                voters[at].applied = *last_index;
            }
            TraceEvent::RaftRecovered {
                server,
                range,
                applied,
                last_index,
                ..
            } if *range == split.parent => {
                if let Some(at) = place(*server) {
                    voters[at].applied = *applied;
                    voters[at].waits &= *applied < split.index && *last_index >= split.index;
                }
            }
            TraceEvent::NodeRestarted { node } => {
                if let Some(at) = place(u64::from(node.get())) {
                    voters[at].starting = true;
                }
            }
            TraceEvent::RangesRestated { ranges, .. } => {
                let Some(at) = node else { continue };
                voters[at].starting = false;
                voters[at].copy = ranges.contains(&split.right);
                if !ranges.contains(&split.parent) {
                    (voters[at].waits, voters[at].applied) = (false, 0);
                }
            }
            TraceEvent::RaftRefused { server, .. } => {
                if let Some(at) = place(*server) {
                    let had = voters[at].waits || voters[at].copy;
                    voters[at] = Voter {
                        lost: had || voters[at].lost,
                        ..Voter::default()
                    };
                }
            }
            TraceEvent::RangeCreated { range, .. } if *range == split.right => {
                if let Some(at) = node {
                    voters[at].copy = true;
                }
            }
            TraceEvent::RangeRemoved { range, .. } => {
                let Some(at) = node else { continue };
                if *range == split.right {
                    voters[at].copy = false;
                }
                if *range == split.parent {
                    if voters[at].waits {
                        let node = split.voters[at];
                        all.push(wrong(record.at, What::Deleted { node }));
                    }
                    (voters[at].waits, voters[at].applied) = (false, 0);
                }
            }
            _ => {}
        }
    }
    judge(now, &mut voters, all);
}

/// Everything that check 26 finds wrong in `records`, a whole run, in order: what
/// [`FirstCopies::found`](super::FirstCopies::found) has to say too.
#[must_use]
pub fn found_plainly(records: &[TraceRecord]) -> Vec<Wrong> {
    let mut all = Vec::new();
    for split in splits(records) {
        of_one(records, &split, &mut all);
    }
    all.sort();
    all
}
