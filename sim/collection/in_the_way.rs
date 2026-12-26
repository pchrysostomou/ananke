//! [`Shape::InTheWay`]: an old replica of X stands over the span of X's right half.
//!
//! X splits while `n` is cut off, and then X moves off `n`. So `n` holds the whole of X, as it was
//! before the split, and nobody feeds it any more. The right half R has `n` for a voter from its
//! birth, and no replica there. At the heal R's leader streams R to `n`, which refuses it for the
//! old replica (SHARD.md §5, the overlap rule), again and again, until it knows that X dropped it.
//! Where R's other follower is down, R commits nothing for as long.
// D-254

use super::*;

/// How long an old replica stood in the way of a new one, as its node saw it.
#[derive(Clone, Copy, Debug)]
pub struct InTheWay {
    /// From the first refusal to the new replica.
    pub made: Duration,
    /// The questions about X that `n` asked from the heal to the proof. The first can come some
    /// milliseconds before the refusal's record: the refused stream's files go in between.
    pub questions: usize,
    /// From the question whose answer proved the removal to the proof.
    pub answered: Duration,
}

/// X's first key, which its descriptor has from the bootstrap on: the split leaves it to X.
fn first_key() -> Bytes {
    let spans = crate::ranges::ranges();
    let x = spans.into_iter().find(|span| span.id == RangeId(X));
    x.expect("the bootstrap places X").start
}

/// The client and the number of the question about X that `record` sends, if it is one of `n`'s:
/// the first of its two reads, which asks the meta range where X's first key is.
fn question(record: &TraceRecord, n: u64) -> Option<(u64, u64)> {
    let TraceEvent::MessageSent { from, payload, .. } = &record.event else {
        return None;
    };
    if *from != server_addr(n) || !is_ranged(payload) {
        return None;
    }
    let request = CollectionRead::decode(payload.clone()).ok()?.request;
    match request.command {
        Command::Lookup { key } if key == first_key() => Some((request.client, request.seq)),
        _ => None,
    }
}

impl Report {
    /// MEASURE: one line of a run, all times in ms from the heal.
    pub fn trail(&self) -> String {
        let n = self.asker;
        let healed = self.marks.get(&Mark::Healed).copied();
        let Some(healed) = healed else { return "no heal".to_owned() };
        let zero = self.records[healed.min(self.records.len() - 1)].at;
        let ms = |at: usize| {
            let t = self.records[at].at;
            if t >= zero {
                t.duration_since(zero).as_micros() as i128
            } else {
                -(zero.duration_since(t).as_micros() as i128)
            }
        };
        let on_n = |at: &usize| node_of(&self.records[*at]) == Some(n);
        let refusals: Vec<i128> = (0..self.records.len())
            .filter(on_n)
            .filter(|&at| matches!(&self.records[at].event, TraceEvent::RaftSnapshotStartOver { reason, .. } if *reason == StartOver::Overlaps))
            .map(ms)
            .collect();
        let made: Vec<i128> = (0..self.records.len())
            .filter(on_n)
            .filter(|&at| matches!(&self.records[at].event, TraceEvent::RangeCreated { range, cause: RangeCause::Snapshot, .. } if *range != X))
            .map(ms)
            .collect();
        let held: Vec<i128> = (0..self.records.len())
            .filter(on_n)
            .filter(|&at| matches!(&self.records[at].event, TraceEvent::RangeCollectionHeld { range, .. } if *range == X))
            .map(ms)
            .collect();
        let mut asked: Vec<((u64, u64), i128)> = (0..self.records.len())
            .filter_map(|at| Some((question(&self.records[at], n)?, ms(at))))
            .collect();
        asked.dedup_by_key(|(id, _)| *id);
        let asked: Vec<i128> = asked.into_iter().map(|(_, at)| at).filter(|at| *at > -2_100_000).collect();
        let ruled: Vec<String> = (0..self.records.len())
            .filter_map(|at| {
                let (server, ruled) = ruling(&self.records[at], X, n)?;
                Some(format!("{}@{}:{}", ms(at), server, if ruled.is_ok() { "ok" } else { "no" }))
            })
            .collect();
        format!(
            "refused {refusals:?} made {made:?} held {held:?} asked {asked:?} ruled {ruled:?} unbuilt {:?}",
            self.unbuilt
        )
    }

    /// How long the old replica stood in the way, in a run of [`Shape::InTheWay`]. None where it
    /// was gone before the first stream of the right half came.
    pub fn in_the_way(&self) -> Result<Option<InTheWay>, String> {
        let (n, healed) = (self.asker, self.at(Mark::Healed));
        let first = |from: usize, found: &dyn Fn(&TraceEvent) -> bool| {
            (from..self.records.len())
                .find(|&at| node_of(&self.records[at]) == Some(n) && found(&self.records[at].event))
        };
        let Some(refused) = first(0, &|event| {
            matches!(event, TraceEvent::RaftSnapshotStartOver { reason, .. }
                if *reason == StartOver::Overlaps)
        }) else {
            return Ok(None);
        };
        let made = first(refused, &|event| {
            matches!(event, TraceEvent::RangeCreated { range, cause: RangeCause::Snapshot, .. }
                if *range != X)
        })
        .ok_or("the right half has no replica on the node")?;
        let proven = first(
            0,
            &|event| matches!(event, TraceEvent::RangeCollectionHeld { range, .. } if *range == X),
        )
        .ok_or("nothing proved the removal")?;
        let mut asked: Vec<((u64, u64), usize)> = (0..proven)
            .filter_map(|at| Some((question(&self.records[at], n)?, at)))
            .collect();
        // One question goes to every voter of the meta range.
        asked.dedup_by_key(|(id, _)| *id);
        let &(_, last) = asked.last().ok_or("a proof without a question")?;
        Ok(Some(InTheWay {
            made: (self.records[made].at).duration_since(self.records[refused].at),
            questions: asked.iter().filter(|(_, at)| *at >= healed).count(),
            answered: (self.records[proven].at).duration_since(self.records[last].at),
        }))
    }
}

impl Bench {
    /// See [`Shape::InTheWay`].
    pub(super) fn in_the_way(&mut self, needed: bool, lost: bool) -> Result<(), String> {
        let [l, m, n] = self.bootstrap_drawn();
        self.cast(l, n);
        self.place(l, l)?;
        self.writes(X, &[l, m, n])?;
        self.leases_ids(l)?;
        self.part(n, &[l, m, 4]);
        let right = self.splits()?;
        self.until_seen(STEP, "the right half has a leader", |seen| {
            [l, m]
                .iter()
                .any(|server| Self::settled(seen, *server, right))
        })?;
        self.lead(right, l)?;
        self.change(X, &[l, m, 4])?;
        self.reaches(&[l, m, 4], X, 3)?;
        // `n` asks inside the cut too, once in every ten timeouts. The heal falls at any point
        // between two of those questions.
        let nanos = u64::try_from(silence().as_nanos()).expect("small");
        let longer = self.draw.below(nanos);
        self.run_for(Duration::from_nanos(longer));
        if needed {
            self.sim.crash(self.node(m));
        }
        let healed = self.now();
        self.mark(Mark::Healed, healed);
        self.sim.heal();
        let lost = match lost {
            true => Some(self.loses_an_answer(healed, l, n)?),
            false => None,
        };
        let what = format!("node {n} has a replica of range {right}");
        self.until(healed, silence() * 4, &what, |record| {
            (node_of(record) == Some(n)
                && matches!(record.event, TraceEvent::RangeCreated { range, .. } if range == right))
            .then_some(())
        })?;
        let up = |other: u64| {
            if needed {
                vec![l, other]
            } else {
                vec![l, m, other]
            }
        };
        self.writes(X, &up(4))?;
        self.writes(right, &up(n))?;
        let came = |record: &TraceRecord| matches!(record.event, TraceEvent::MessageDelivered { id, .. } if Some(id) == lost);
        match self.report.records.iter().any(came) {
            true => Err("the answer that was to be lost came".into()),
            false => Ok(()),
        }
    }

    /// `n`'s next question about X is answered by `l`, which leads the meta range, and the answer
    /// never comes: it stays on its way for good. The number of its message.
    fn loses_an_answer(&mut self, from: usize, l: u64, n: u64) -> Result<MessageId, String> {
        let what = "the question whose answer is lost";
        let (asked, id) = self.until(from, silence() * 2, what, |record| question(record, n))?;
        let what = "the answer that is lost";
        let (_, answer) = self.until(asked, STEP, what, |record| {
            let TraceEvent::MessageSent {
                id: message,
                from,
                to,
                payload,
            } = &record.event
            else {
                return None;
            };
            (*from == server_addr(l)
                && *to == server_addr(n)
                && RangedResponse::decode(payload.clone())
                    .is_ok_and(|answer| (answer.response.client, answer.response.seq) == id))
            .then_some(*message)
        })?;
        // By the next look its last byte is written, and it cannot have arrived yet.
        self.sim.run_for(SLICE);
        match self.sim.hold_frames(self.node(l), self.node(n)) {
            0 => Err("the answer was not on its way".into()),
            _ => Ok(answer),
        }
    }
}
