//! A node that counts as lost is not lost ([`old_store`]): its machine runs on, or its disk is started again later.
//!
//! A blank machine gets the order `replace` while the old one of the same node still runs. By the seed both of the
//! others hear the old one, or one of them does, or nobody from the start on. Then it falls silent: it is cut off and
//! runs on, or it loses its power and keeps its disk. Later it is there again, at its old address, at one of eight
//! places (`Back`): while the order is under way, just behind it, or once the new store is settled.
//!
//! What is asked beside the checks of [`super::course`]:
//!
//! - While one of the others hears the old store the order says so, and nothing is written. No `Take` and no write of
//!   the order comes before nobody has heard it for nine seconds.
//! - Who has the new store on its disk leads nothing by the vote of the old one, and commits nothing by its yes.
//! - Alone, or with one of the others, the old store comes to no write.
//! - It hears that another disk has its place, ends, and sends nothing more.
// D-323

use super::*;

/// When the old store is there again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Back {
    /// Between S2 and S4. The new node does not hear one of the two others then, so no `Take` goes out meanwhile.
    Orders,
    /// One of the others has the new store, and the other one writes it yet.
    Takes,
    /// Both have it, and the new node has not written yet that it has its place.
    Joins,
    /// Just behind that.
    Placed,
    /// The new store is settled.
    Settled,
    /// It is settled, and one of the two others is away.
    One,
    /// It is settled, and the old store hears nobody at first.
    Alone,
    /// It is settled, and only one of the two others is there with the old store.
    Two,
}

const BACK: [Back; 8] = [
    Back::Orders,
    Back::Takes,
    Back::Joins,
    Back::Placed,
    Back::Settled,
    Back::One,
    Back::Alone,
    Back::Two,
];

impl Back {
    fn step(self) -> &'static str {
        match self {
            Self::Orders => "the old store is back between S2 and S4",
            Self::Takes => "the old store is back between the two S4",
            Self::Joins => "the old store is back between S4 and S6",
            Self::Placed => "the old store is back just behind S6",
            Self::Settled => "the old store is back much later",
            Self::One => "the old store is back while one of the others is away",
            Self::Alone => "the old store is back and hears nobody",
            Self::Two => "the old store is back with one of the others alone",
        }
    }
}

/// The old one's machine.
struct Old {
    at: NodeId,
    node: u64,
    /// Whether it runs on and is cut off where it falls silent. Else it loses its power.
    runs: bool,
}

impl Old {
    /// Nobody hears it from now on.
    fn falls_silent(&self, it: &mut Course) {
        if self.runs {
            let all = it.places.values().map(|(_, at)| *at).collect::<Vec<_>>();
            it.cluster.sim.partition(&[self.at], &all);
        } else {
            it.cluster.sim.crash(self.at);
        }
    }

    /// Its machine has power again, and no cut that there was before is left. Gives where the trace stood then.
    fn is_back(&self, it: &mut Course) -> usize {
        let mark = it.cluster.sim.trace_len();
        it.cluster.sim.heal();
        self.starts_again(it);
        mark
    }

    fn starts_again(&self, it: &mut Course) {
        if !self.runs {
            it.cluster.sim.restart(self.at);
            let config = file(self.node, |id| id);
            starts(&it.cluster.sim, self.at, config, it.rules);
        }
    }

    /// Whether a record says that it ends, since another disk has its place.
    fn ends(&self) -> impl Fn(&TraceRecord) -> bool {
        let at = self.at;
        move |record| {
            let words = "another disk has taken the place of this one (count 2)";
            record.node == Some(at)
                && matches!(&record.event, TraceEvent::RaftServerFailed { reason, .. } if reason.contains(words))
        }
    }
}

/// Whether a record is the write of node `of` by which it has another store of node `first` than `lost`.
pub(super) fn has_it(of: u64, first: u64, lost: u64) -> impl Fn(&TraceRecord) -> bool {
    move |record| {
        let TraceEvent::NodeWritten {
            node,
            known,
            stores,
            ..
        } = &record.event
        else {
            return false;
        };
        let mut all = known.iter().zip(stores);
        *node == of && all.any(|(id, store)| *id == first && *store != lost)
    }
}

/// For how long nobody has heard the old store where something is written or asked for: the ten seconds are counted
/// whole, and the last one may have just begun.
const QUIET: Duration = Duration::from_secs(9);

/// What may lie between the answers by which a new store goes on and what it does then.
const GOES_ON: Duration = Duration::from_secs(1);

/// What is wrong in `records` with the old store of node `first`, whose machine is `old`: with what others do by its
/// word, or with what it does itself.
pub(super) fn against(
    records: &[TraceRecord],
    lost: &[u64],
    first: u64,
    old: NodeId,
) -> Option<String> {
    let lost = *lost.first()?;
    let others: Vec<u64> = [1, 2, 3].into_iter().filter(|id| *id != first).collect();
    let new = server_addr(10 + first);
    let by = |at: SocketAddr| others.iter().copied().find(|id| server_addr(*id) == at);
    let mut sent = BTreeMap::new();
    // Who has the new store on its disk, and when the others heard the old one.
    let (mut has, mut heard) = (BTreeSet::new(), Vec::<Instant>::new());
    let mut ended = false;
    let mut votes: BTreeSet<(u64, u64, u64)> = BTreeSet::new();
    let mut acks: BTreeMap<(u64, u64, u64), u64> = BTreeMap::new();
    let mut leads: BTreeSet<(u64, u64, u64)> = BTreeSet::new();
    let beside = |heard: &[Instant], now: Instant| {
        let late = heard.iter().rev().find(|at| **at + GOES_ON < now);
        late.is_some_and(|at| now < *at + QUIET)
    };
    for record in records {
        match &record.event {
            TraceEvent::NodeWritten { node, state, .. } if *node == first => {
                let writes = *state == "replace" && beside(&heard, record.at);
                if writes && has.is_empty() {
                    return Some(format!(
                        "node {first} writes its order while the old store is heard"
                    ));
                }
            }
            TraceEvent::NodeWritten { node, .. } if has_it(*node, first, lost)(record) => {
                has.insert(*node);
            }
            TraceEvent::RaftServerFailed { .. } if record.node == Some(old) => ended = true,
            TraceEvent::MessageSent {
                id,
                from,
                to,
                payload,
                ..
            } => {
                if ended && record.node == Some(old) {
                    return Some(format!("the old store of node {first} sends after its end"));
                }
                let Read::Whole(head, _) = Head::read(payload.bytes()) else {
                    continue;
                };
                if *from == new && head.kind == Kind::Take && beside(&heard, record.at) {
                    return Some(format!(
                        "node {first} asks for its place while the old store is heard"
                    ));
                }
                if by(*to).is_some() {
                    sent.insert(*id, (head.store, payload.clone()));
                }
            }
            TraceEvent::MessageDelivered { id, to, .. } => {
                let Some((of, (store, payload))) = by(*to).zip(sent.get(id)) else {
                    continue;
                };
                if *store == lost {
                    if !has.contains(&of) {
                        heard.push(record.at);
                    }
                    continue;
                }
                for (range, message) in raft::messages_of(payload) {
                    match message {
                        Message::RequestVoteResponse {
                            term,
                            granted: true,
                            ..
                        } => {
                            votes.insert((of, range, term));
                        }
                        Message::AppendEntriesResponse {
                            term,
                            success: true,
                            match_index,
                            ..
                        } => {
                            let most = acks.entry((of, range, term)).or_default();
                            *most = match_index.max(*most);
                        }
                        _ => {}
                    }
                }
            }
            TraceEvent::RaftLeader {
                server,
                range,
                term,
                ..
            } => {
                let it = (*server, *range, *term);
                leads.insert(it);
                if has.contains(server) && !votes.contains(&it) {
                    return Some(format!(
                        "node {server} leads range {range} in term {term} by the old store's vote"
                    ));
                }
            }
            TraceEvent::RaftCommit {
                server,
                range,
                term,
                index,
            } => {
                let it = (*server, *range, *term);
                let most = acks.get(&it).copied().unwrap_or_default();
                if has.contains(server) && leads.contains(&it) && most < *index {
                    return Some(format!(
                        "node {server} commits {index} in range {range} by the old store's yes, the others have {most}"
                    ));
                }
            }
            _ => {}
        }
    }
    None
}

/// The course of this module's head.
///
/// # Errors
///
/// What is wrong, or which step did not come.
pub fn old_store(seed: u64, rules: Variant) -> Result<Steps, String> {
    let (first, back) = (1 + seed % 3, BACK[(seed % 8) as usize]);
    let (runs, hears) = ((seed / 8).is_multiple_of(2), seed / 3 % 3);
    let drawn = |most: u64| Duration::from_micros(seed * 7919 % (most * 1000));
    let (mut it, wrote) = founded(seed, rules, vec![first]);
    let mut steps = Steps::new();
    let mut others: Vec<u64> = [1, 2, 3].into_iter().filter(|id| *id != first).collect();
    if (seed / 5).is_multiple_of(2) {
        others.reverse();
    }
    let (near, far) = (others[0], others[1]);
    let [one, other] = [near, far].map(|id| it.places[&id].1);
    let old = Old {
        at: it.places[&first].1,
        node: first,
        runs,
    };
    it.old = Some(old.at);
    let order = it.is_ordered(first);
    let (new, lost) = (it.places[&first].1, it.lost[0]);
    let writes = |records: &[TraceRecord]| {
        let replaces = |record: &TraceRecord| matches!(record.event, TraceEvent::NodeWritten { node, store, .. } if node == first && store != lost);
        records.iter().any(replaces)
    };
    match hears {
        0 => {}
        1 => it.cluster.sim.partition(&[old.at], &[other]),
        _ => old.falls_silent(&mut it),
    }
    cuts(seed, &wrote, 1);
    if hears < 2 {
        it.cluster.sim.run_for(Duration::from_secs(15));
        let records = it.cluster.sim.trace_from(order);
        let says = |record: &TraceRecord| {
            matches!(record.event, TraceEvent::NodeReplaceWaits { node, why: "old runs", of, .. }
                if node == first && (of == near || hears == 0))
        };
        if !records.iter().any(says) {
            return it.fails(format!("the order of node {first} does not say who runs"));
        }
        if writes(&records) {
            return it.fails(format!("node {first} writes while the old store runs"));
        }
        let step = ["both hear the old store", "one hears the old store"][hears as usize];
        *steps.entry(step).or_default() += 1;
        old.falls_silent(&mut it);
    }
    let silent = it.cluster.sim.trace_len();
    it.cluster.sim.run_for(Duration::from_secs(8));
    if back == Back::Takes {
        it.cluster.sim.set_disk_delay(other, SLOW.0, SLOW.1);
    }
    let ordered = |record: &TraceRecord| matches!(record.event, TraceEvent::NodeWritten { node, state: "replace", .. } if node == first);
    let step = Duration::from_millis(1);
    if since(&mut it.cluster.sim, silent, step, ordered).is_none() {
        return it.fails(format!("the new node {first} never writes its order"));
    }

    // While the order is under way.
    let mut mark = None;
    match back {
        Back::Orders => {
            it.cluster.sim.partition(&[new], &[other]);
            it.cluster.sim.run_for(drawn(900));
            old.is_back(&mut it);
            it.cluster.sim.partition(&[new], &[other]);
            it.cluster.sim.run_for(Duration::from_secs(5));
            it.cluster.sim.heal();
            it.cluster.sim.run_for(Duration::from_secs(2) + drawn(3000));
            let sim = &it.cluster.sim;
            let taken = |of| sim.trace_from(silent).iter().any(has_it(of, first, lost));
            if taken(near) || taken(far) {
                return it.fails(format!("node {first} gets its place beside the old store"));
            }
            // Somebody stops it, so the order goes on. It is there once more later.
            old.falls_silent(&mut it);
        }
        Back::Takes => {
            since(&mut it.cluster.sim, silent, step, has_it(near, first, lost));
            it.cluster.sim.run_for(drawn(15));
            let is = has_it(far, first, lost);
            let between = !it.cluster.sim.trace_from(silent).iter().any(is);
            mark = Some(old.is_back(&mut it));
            *steps.entry("the second S4 is not over then").or_default() += usize::from(between);
        }
        Back::Joins => {
            it.cluster.sim.set_disk_delay(new, SLOW.0, SLOW.1);
            for id in [near, far] {
                since(&mut it.cluster.sim, silent, step, has_it(id, first, lost));
            }
            it.cluster.sim.run_for(drawn(40));
            let is = has_its_place(first);
            let before = !it.cluster.sim.trace_from(order).iter().any(is);
            mark = Some(old.is_back(&mut it));
            *steps.entry("S6 is not over then").or_default() += usize::from(before);
        }
        _ => {}
    }
    if comes(&mut it.cluster.sim, order, has_its_place(first)).is_none() {
        return it.fails(format!("the new store of node {first} gets no place"));
    }
    *steps.entry("the new one has its place").or_default() += 1;
    for at in [new, other] {
        let none = Duration::ZERO;
        it.cluster.sim.set_disk_delay(at, none, none);
    }
    cuts(seed, &wrote, 2);
    if back == Back::Placed {
        it.cluster.sim.run_for(drawn(1000));
        mark = Some(old.is_back(&mut it));
    }
    if comes(&mut it.cluster.sim, order, is_settled(first)).is_none() {
        return it.fails(format!("the new store of node {first} is not settled"));
    }
    *steps.entry("the new one is settled").or_default() += 1;

    // Later.
    let mark = if let Some(mark) = mark {
        mark
    } else {
        it.cluster.sim.run_for(drawn(3000));
        match back {
            Back::One => {
                it.cluster.sim.crash(other);
                old.is_back(&mut it)
            }
            Back::Two => {
                it.cluster.sim.crash(other);
                it.cluster.sim.crash(new);
                old.is_back(&mut it)
            }
            Back::Alone => {
                old.is_back(&mut it);
                it.cluster.sim.partition(&[old.at], &[new, one, other]);
                let alone = it.cluster.sim.trace_len();
                it.cluster.sim.run_for(Duration::from_secs(12));
                let leads = |record: &TraceRecord| {
                    record.node == Some(old.at)
                        && matches!(
                            record.event,
                            TraceEvent::RaftLeader { .. } | TraceEvent::RaftServerFailed { .. }
                        )
                };
                let records = it.cluster.sim.trace_from(alone);
                if let Some(record) = records.iter().find(|record| leads(record)) {
                    return it.fails(format!("alone the old store does {:?}", record.event));
                }
                let mark = it.cluster.sim.trace_len();
                it.cluster.sim.heal();
                mark
            }
            _ => old.is_back(&mut it),
        }
    };
    if comes(&mut it.cluster.sim, mark, old.ends()).is_none() {
        return it.fails(format!("the old store of node {first} runs on"));
    }
    *steps.entry("the old one ends").or_default() += 1;
    *steps.entry(back.step()).or_default() += 1;
    let was = if runs {
        "it was cut off and ran on"
    } else {
        "it was started again"
    };
    *steps.entry(was).or_default() += 1;
    if back == Back::Two {
        let wrote = || wrote.lock().expect("no client panics").writes;
        let before = wrote();
        it.cluster.sim.run_for(Duration::from_secs(8));
        if wrote() != before {
            return it.fails(format!("node {near} writes with nobody but the old store"));
        }
        it.starts_anew(first);
    }
    if matches!(back, Back::One | Back::Two) {
        it.starts_anew(far);
    }
    it.cluster.sim.run_for(Duration::from_secs(5));
    ends(it, &wrote, 1 + seed / 24 % 3, steps)
}
