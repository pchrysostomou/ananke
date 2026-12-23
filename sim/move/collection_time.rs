//! The commit-to-collection measurement for the directed Q27 crash scenario.

use super::*;

impl CollectionCrash {
    /// Time from the leader's first commit covering the final replacement
    /// entry to the outgoing replica's durable collection in shape (c).
    ///
    /// # Errors
    ///
    /// The trace lacks the collection or a committed and applied replacement.
    pub fn commit_to_collection(&self) -> Result<Duration, String> {
        let removal = self
            .records
            .iter()
            .position(|r| {
                r.node.is_some_and(|id| u64::from(id.get()) == SOURCE)
                    && matches!(
                        r.event,
                        TraceEvent::RangeRemoved {
                            range: FIRST_RANGE,
                            cause: RangeRemovedCause::Collected,
                            ..
                        }
                    )
            })
            .ok_or("no collection of the outgoing replica")?;
        let committed = replacement_commit(&self.records[..removal])?;
        Ok(self.records[removal].at.duration_since(committed))
    }
}

// Shape (c) makes one change, with its source isolated. The operator's Done
// is observed after the commit and the followers may trace that commit later.
fn replacement_commit(records: &[TraceRecord]) -> Result<Instant, &'static str> {
    let target = [1, 2, DESTINATION];
    let mut trace = records.iter();
    trace
        .find(|r| {
            matches!(
                r.event,
                TraceEvent::RebalanceMove {
                    range: FIRST_RANGE,
                    from: SOURCE,
                    to: DESTINATION,
                    phase: RebalancePhase::Began
                }
            )
        })
        .ok_or("the replacement did not begin")?;
    let (node, term) = trace
        .find_map(|r| match &r.event {
            TraceEvent::RaftChangeAccepted {
                range: FIRST_RANGE,
                voters,
                term,
                ..
            } if voters == &target => Some((r.node?, *term)),
            _ => None,
        })
        .ok_or("the range leader did not accept the replacement")?;
    let leader = u64::from(node.get());

    // A snapshot can restate the same voters. Require an actual log append at
    // this configuration's index, and retain its term and payload identity.
    let mut previous = None;
    let (index, hash) = trace
        .find_map(|r| {
            let prior: &TraceRecord = previous.replace(r)?;
            if prior.node != Some(node) || r.node != Some(node) {
                return None;
            }
            match (&prior.event, &r.event) {
                (
                    TraceEvent::RaftAppend {
                        server,
                        range: FIRST_RANGE,
                        index,
                        entry_term,
                        hash,
                    },
                    TraceEvent::RaftConfig {
                        server: configured,
                        range: FIRST_RANGE,
                        index: at,
                        old,
                        joint: false,
                        new,
                        ..
                    },
                ) if *server == leader
                    && server == configured
                    && index == at
                    && *entry_term == term
                    && old == &target
                    && new.is_empty() =>
                {
                    Some((*index, *hash))
                }
                _ => None,
            }
        })
        .ok_or("the range leader did not append the final configuration")?;
    let commit = trace.find(|r| matches!(
        r.event, TraceEvent::RaftCommit { range: FIRST_RANGE, index: through, .. } if through >= index
    )).ok_or("no commit covered the final configuration")?;
    if commit.node != Some(node)
        || !matches!(commit.event,
        TraceEvent::RaftCommit { server, term: current, .. } if (server, current) == (leader, term))
    {
        return Err("the first covering commit was not the accepting leader's");
    }
    let before_commit = &records[..records.len() - trace.len() - 1];
    let in_office = before_commit.iter().rev().find_map(|r| match r.event {
        TraceEvent::NodeCrashed { node: stopped } if stopped == node => Some(false),
        TraceEvent::RaftRecovered {
            range: FIRST_RANGE,
            server,
            ..
        } if server == leader => Some(false),
        TraceEvent::RaftTerm {
            range: FIRST_RANGE,
            server,
            term: current,
            role,
            ..
        } if server == leader => Some(current == term && role == "leader"),
        _ => None,
    });
    if in_office != Some(true) {
        return Err("the accepting leader left office before the commit");
    }
    trace.find(|r| r.node == Some(node) && matches!(
        &r.event, TraceEvent::RangeDescriptor { range: FIRST_RANGE, index: at, voters, .. }
            if *at == index && voters == &target
    )).ok_or("the committing leader did not apply the replacement descriptor")?;
    if !trace.any(|r| r.node == Some(node) && matches!(
        r.event, TraceEvent::RaftApply { server, range: FIRST_RANGE, index: at, entry_term, hash: applied, .. }
            if (server, at, entry_term, applied) == (leader, index, term, hash)
    )) {
        return Err("the applied entry did not match the appended replacement");
    }
    Ok(commit.at)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_collection_clock_requires_the_leaders_commit_of_the_applied_replacement() {
        let mut run = crash_collecting(0, RangeVariants::correct());
        let records = &mut run.records;
        let index = records
            .iter()
            .find_map(|r| match &r.event {
                TraceEvent::RangeDescriptor {
                    range: FIRST_RANGE,
                    index,
                    voters,
                    ..
                } if voters == &[1, 2, DESTINATION] => Some(*index),
                _ => None,
            })
            .expect("the descriptor excluding node 3");
        let at = records.iter().position(|r| matches!(r.event,
            TraceEvent::RaftCommit { range: FIRST_RANGE, index: through, .. } if through >= index
        )).unwrap();
        let original = records[at].clone();
        let TraceEvent::RaftCommit {
            server: leader,
            term,
            ..
        } = original.event
        else {
            unreachable!()
        };
        assert_eq!(replacement_commit(records), Ok(original.at));

        // The followers still record the entry as committed. Their later times
        // must not stand in for the missing crossing on the range leader.
        if let TraceEvent::RaftCommit { range, .. } = &mut records[at].event {
            *range = META_RANGE;
        }
        assert_eq!(
            replacement_commit(records),
            Err("the first covering commit was not the accepting leader's")
        );
        records[at] = original.clone();

        let mut step_down = records[..at].iter().rev().find(|r| matches!(r.event,
            TraceEvent::RaftTerm { server, range: FIRST_RANGE, term: current, role: "leader", .. }
                if (server, current) == (leader, term)
        )).unwrap().clone();
        step_down.at = original.at;
        step_down.decided = original.at;
        if let TraceEvent::RaftTerm { role, .. } = &mut step_down.event {
            *role = "follower";
        }
        records.insert(at, step_down);
        assert_eq!(
            replacement_commit(records),
            Err("the accepting leader left office before the commit")
        );
        records.remove(at);

        let apply = records[at + 1..]
            .iter_mut()
            .find(|r| {
                matches!(r.event,
                    TraceEvent::RaftApply { server, range: FIRST_RANGE, index: entry, .. }
                        if (server, entry) == (leader, index)
                )
            })
            .unwrap();
        if let TraceEvent::RaftApply { hash, .. } = &mut apply.event {
            *hash ^= 1;
        }
        assert_eq!(
            replacement_commit(records),
            Err("the applied entry did not match the appended replacement")
        );
    }
}
