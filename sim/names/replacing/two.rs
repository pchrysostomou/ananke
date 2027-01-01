//! Two blank machines get the same order ([`two_machines`]), each with the file of the node that is lost.
//!
//! Each of them draws a store of its own, and both want the place under the same count. On half of the seeds their
//! seconds lie within 1 ms of each other, most of them closer, and each message takes a
//! time of its own, so that their `Take`s can come to the two others in two orders. On the other
//! half one of those two has a slow disk, and is asked again before it has written its list. Then one of the machines
//! has the place on both lists, or each of them has it on one. Where one has it the other one waits, and by the seed
//! the first one is lost later and the other one gets its place. Where none has it one of them is stopped, and the
//! one that is left gets the place.
//!
//! What is asked beside the checks of [`super::course`]:
//!
//! - Nobody writes two stores of one node under one count.
//! - Whoever votes as that node has its store on the lists of both others, so the two never vote both.
// D-323

use ananke_env::sim::NetFaults;

use super::*;

/// What is wrong in `records` with the two machines that want the place of node `first` from the places `both`.
pub(super) fn against(records: &[TraceRecord], first: u64, both: [u64; 2]) -> Option<String> {
    let both = both.map(server_addr);
    let mut given: BTreeMap<(u64, u64, u64), u64> = BTreeMap::new();
    let mut lists: BTreeMap<u64, Vec<u64>> = BTreeMap::new();
    let mut stores: BTreeMap<SocketAddr, u64> = BTreeMap::new();
    for record in records {
        match &record.event {
            TraceEvent::NodeWritten {
                node,
                known,
                counts,
                stores: its,
                ..
            } if *node != first => {
                for ((id, count), store) in known.iter().zip(counts).zip(its) {
                    let before = *given.entry((*node, *id, *count)).or_insert(*store);
                    if before != *store {
                        return Some(format!(
                            "node {node} writes two stores of node {id} under count {count}"
                        ));
                    }
                }
                lists.insert(*node, its.clone());
            }
            TraceEvent::MessageSent { from, payload, .. } if both.contains(from) => {
                if let Read::Whole(head, _) = Head::read(payload.bytes()) {
                    stores.insert(*from, head.store);
                }
                let voted = raft::messages_of(payload).into_iter().any(|(_, message)| {
                    matches!(message, Message::RequestVoteResponse { granted: true, .. })
                });
                let store = stores.get(from).copied().unwrap_or_default();
                let lacks = lists.iter().find(|(_, stores)| !stores.contains(&store));
                if let Some((id, _)) = lacks.filter(|_| voted) {
                    return Some(format!(
                        "a machine votes as node {first}, and node {id} does not have its store"
                    ));
                }
            }
            _ => {}
        }
    }
    None
}

/// Two blank machines want the place of a lost node.
///
/// # Errors
///
/// What is wrong, or which step did not come.
pub fn two_machines(seed: u64, rules: Variant) -> Result<Steps, String> {
    let first = 1 + seed % 3;
    let drawn = |most: u64| Duration::from_micros(seed * 7919 % (most * 1000));
    let (mut it, wrote) = founded(seed, rules, vec![first]);
    let mut steps = Steps::new();
    it.cluster.sim.crash(it.places[&first].1);
    it.cluster.sim.run_for(away(seed));
    // The second one is at an address that no other node has in this course.
    let places = [10 + first, 11 + first % 3];
    let close = seed.is_multiple_of(2);
    let between = if close {
        let micros = seed * 7919 % 1000;
        Duration::from_micros(micros * micros / 1000)
    } else {
        drawn(4000)
    };
    if close {
        // By itself each message takes one millisecond, so two of them come to both of the others in one order.
        it.cluster.sim.set_net(NetFaults {
            delay_min: Duration::from_micros(500),
            delay_max: Duration::from_millis(3),
            ..NetFaults::default()
        });
    }
    let order = it.is_ordered_at(first, places[0]);
    let one = it.places[&first].1;
    it.cluster.sim.run_for(between);
    it.is_ordered_at(first, places[1]);
    it.lost.truncate(1);
    let machines = [one, it.places[&first].1];
    it.two = Some(places);
    cuts(seed, &wrote, 1);
    // `NODE` is written in eight operations, so this one needs one or two seconds for its list, and the new node asks
    // again each second.
    let slow = it.places[&(1 + (first + seed / 8 % 2) % 3)].1;
    if !close {
        let (least, most) = (Duration::from_millis(130), Duration::from_millis(250));
        it.cluster.sim.set_disk_delay(slow, least, most);
    }
    it.cluster.sim.run_for(Duration::from_secs(30));
    let none = Duration::ZERO;
    it.cluster.sim.set_disk_delay(slow, none, none);

    let member = |sim: &Sim, of: NodeId| {
        let has = has_its_place(first);
        let mut all = sim.trace_from(order).into_iter();
        all.any(|record| record.node == Some(of) && has(&record))
    };
    let store = |sim: &Sim, of: NodeId| {
        let records = sim.trace_from(order);
        records.iter().rev().find_map(|record| match record.event {
            TraceEvent::NodeWritten { store, .. } if record.node == Some(of) => Some(store),
            _ => None,
        })
    };
    let has = machines.map(|at| member(&it.cluster.sim, at));
    let waits = |sim: &Sim, mark: usize, of: NodeId| {
        let records = sim.trace_from(mark);
        records.iter().rev().find_map(|record| match record.event {
            TraceEvent::NodeReplaceWaits { why, .. } if record.node == Some(of) => Some(why),
            _ => None,
        })
    };
    let second = match has {
        [true, true] => {
            return it.fails(format!("both machines have the place of node {first}"));
        }
        [false, false] => {
            for at in machines {
                let why = waits(&it.cluster.sim, order, at);
                if why != Some("another store") {
                    return it.fails(format!("no machine has the place, and one says {why:?}"));
                }
            }
            *steps
                .entry("none has the place until one is stopped")
                .or_default() += 1;
            let stops = (seed / 4 % 2) as usize;
            it.lost.extend(store(&it.cluster.sim, machines[stops]));
            it.cluster.sim.crash(machines[stops]);
            Some(1 - stops)
        }
        [one, _] => {
            let (has, other) = if one { (0, 1) } else { (1, 0) };
            *steps.entry("one of the two has the place").or_default() += 1;
            // Each of them had it on one list before, and then a later count was given.
            let later = it.cluster.sim.trace_from(order).iter().any(|record| {
                matches!(&record.event, TraceEvent::NodeWritten { node, state: "member", known, counts, .. }
                    if *node == first && known.iter().zip(counts).any(|(id, count)| *id == first && *count > 2))
            });
            if later {
                *steps
                    .entry("it has the place under a later count")
                    .or_default() += 1;
            }
            it.places.insert(first, (places[has], machines[has]));
            if comes(&mut it.cluster.sim, order, is_settled(first)).is_none() {
                return it.fails(format!("the new store of node {first} is not settled"));
            }
            let says = waits(&it.cluster.sim, order, machines[other]);
            if !matches!(says, Some("another store" | "old runs")) {
                return it.fails(format!("the other machine says {says:?}"));
            }
            // By the seed the other one goes on waiting to the end, or it is the one that is left.
            let goes = (seed / 4).is_multiple_of(2);
            if goes {
                it.lost.extend(store(&it.cluster.sim, machines[has]));
                it.cluster.sim.crash(machines[has]);
            }
            goes.then_some(other)
        }
    };
    cuts(seed, &wrote, 2);
    if let Some(left) = second {
        let mark = it.cluster.sim.trace_len();
        it.places.insert(first, (places[left], machines[left]));
        if comes(&mut it.cluster.sim, mark, has_its_place(first)).is_none() {
            return it.fails(format!(
                "the machine that is left gets no place as node {first}"
            ));
        }
        *steps
            .entry("the one that is left gets the place")
            .or_default() += 1;
        if comes(&mut it.cluster.sim, mark, is_settled(first)).is_none() {
            return it.fails(format!(
                "the store that is left is not settled as node {first}"
            ));
        }
    }
    *steps.entry("their seconds are close").or_default() += usize::from(close);
    ends(it, &wrote, 1 + seed / 24 % 3, steps)
}
