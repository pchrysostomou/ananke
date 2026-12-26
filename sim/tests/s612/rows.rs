// Trial only, never merged (MARK-s612): the classes of the ranges at the last heal.
fn s6_rows_of(
    seed: u64,
    records: &[ananke_env::sim::TraceRecord],
    heal: ananke_env::Instant,
    ended: ananke_env::Instant,
) -> Vec<S6Row> {
    use std::collections::{BTreeMap, BTreeSet};
    use std::time::Duration;
    use ananke_env::TraceEvent as E;
    // A store that the last heal's start finds lost is refused a moment after the heal.
    let grace = heal + Duration::from_millis(100);
    let node = |r: &ananke_env::sim::TraceRecord| r.node.map_or(0, |n| u64::from(n.get()));
    let (mut held, mut back) = (BTreeSet::new(), BTreeSet::new());
    let mut lost: BTreeSet<u64> = BTreeSet::new();
    let mut voters: BTreeMap<u64, (u64, Vec<u64>)> = BTreeMap::new();
    let mut config: BTreeMap<u64, (u64, Vec<u64>)> = BTreeMap::new();
    let mut at_heal: Option<(BTreeSet<(u64, u64)>, BTreeSet<u64>)> = None;
    let mut gone: BTreeSet<u64> = BTreeSet::new();
    let (mut writes, mut sent) = (BTreeSet::new(), BTreeMap::new());
    let mut proposed: BTreeMap<u64, BTreeSet<u64>> = BTreeMap::new();
    let mut upto: BTreeMap<u64, u64> = BTreeMap::new();
    let mut asked: BTreeMap<u64, Duration> = BTreeMap::new();
    let mut led: BTreeMap<u64, Duration> = BTreeMap::new();
    let mut offices: BTreeMap<u64, u64> = BTreeMap::new();
    let mut first: BTreeMap<u64, Duration> = BTreeMap::new();
    let mut leads: BTreeMap<u64, u64> = BTreeMap::new();
    for r in records {
        let after = r.at >= heal;
        if after && at_heal.is_none() {
            at_heal = Some((held.clone(), voters.keys().copied().collect()));
            led = leads.keys().map(|range| (*range, Duration::ZERO)).collect();
        }
        match &r.event {
            E::RangeCreated { range, generation, voters: named, .. } => {
                held.insert((*range, node(r)));
                if lost.contains(&node(r)) {
                    back.insert((*range, node(r)));
                }
                let known = voters.entry(*range).or_insert((*generation, named.clone()));
                if !after && *generation >= known.0 {
                    *known = (*generation, named.clone());
                }
            }
            E::RangeDescriptor { range, generation, voters: named, .. } if !after => {
                let known = voters.entry(*range).or_insert((*generation, named.clone()));
                if *generation >= known.0 {
                    *known = (*generation, named.clone());
                }
            }
            E::RaftConfig { range, index, old, joint, .. } if !after && !joint => {
                let known = config.entry(*range).or_insert((*index, old.clone()));
                if *index >= known.0 {
                    *known = (*index, old.clone());
                }
            }
            E::RaftRecovered { server, range, .. } => {
                held.insert((*range, *server));
            }
            E::RangeRemoved { range, .. } => {
                held.remove(&(*range, node(r)));
            }
            E::RangeSubsumed { .. } => {
                gone.insert(0);
            }
            E::RaftReplicaRefused { server, range } => {
                held.remove(&(*range, *server));
            }
            E::RaftRefused { server, .. } => {
                held.retain(|(_, on)| on != server);
                back.retain(|(_, on)| on != server);
                if r.at <= grace {
                    lost.insert(*server);
                    if let Some((held, _)) = &mut at_heal {
                        held.retain(|(_, on)| on != server);
                    }
                }
            }
            E::RaftLeader { server, range, .. } => {
                leads.insert(*range, *server);
                if after {
                    led.entry(*range).or_insert(r.at.duration_since(heal));
                    *offices.entry(*range).or_default() += 1;
                }
            }
            E::RaftQuorumLost { range, .. } => {
                leads.remove(range);
            }
            E::NodeCrashed { node } => leads.retain(|_, on| *on != u64::from(node.get())),
            E::ClientInvoke { client, seq, op } if !format!("{op:?}").starts_with("Get") => {
                writes.insert((*client, *seq));
            }
            E::ClientSend { client, seq, range, invoked, .. } if writes.contains(&(*client, *invoked)) => {
                sent.insert((*client, *seq), *range);
                if after {
                    asked.entry(*range).or_insert(r.at.duration_since(heal));
                }
            }
            E::RaftProposed { range, client, seq, index, .. } if sent.contains_key(&(*client, *seq)) => {
                proposed.entry(*range).or_default().insert(*index);
            }
            E::RaftCommit { range, index, .. } => {
                let before = upto.entry(*range).or_default();
                if index > before {
                    let news = proposed.get(range).is_some_and(|of| of.range(*before + 1..=*index).next().is_some());
                    if after && news {
                        first.entry(*range).or_insert(r.at.duration_since(heal));
                    }
                    *before = *index;
                }
            }
            _ => {}
        }
    }
    let Some((held, ranges)) = at_heal else { return Vec::new() };
    ranges
        .into_iter()
        .map(|range| {
            let of = config.get(&range).or_else(|| voters.get(&range)).map(|(_, v)| v.clone()).unwrap_or_default();
            let logs = of.iter().filter(|v| held.contains(&(range, **v))).count();
            let refused = of.iter().filter(|v| !held.contains(&(range, **v)) && lost.contains(v)).count();
            let (rebuilt, whole) = (of.iter().filter(|v| held.contains(&(range, **v)) && lost.contains(v)).count(), of.len() - logs - refused);
            S6Row {
                seed,
                range,
                class: format!("voters {} logs {logs} (of them rebuilt {rebuilt}) refused {refused} placeholders {whole}", of.len()),
                asked: asked.get(&range).copied(),
                led: led.get(&range).copied(),
                offices: offices.get(&range).copied().unwrap_or(0),
                committed: first.get(&range).copied(),
                left: ended.duration_since(heal),
            }
        })
        .collect()
}

fn s6_print(name: &str, seen: Vec<(Option<String>, Vec<S6Row>)>) {
    use std::collections::BTreeMap;
    use std::time::Duration;
    let of = |mut all: Vec<Duration>| {
        all.sort_unstable();
        let at = |p: usize| all.get((all.len() * p / 100).min(all.len().saturating_sub(1))).copied().unwrap_or_default().as_millis();
        format!("n {} median {} p90 {} p99 {} most {}", all.len(), at(50), at(90), at(99), at(100))
    };
    let reds: Vec<&String> = seen.iter().filter_map(|(red, _)| red.as_ref()).collect();
    println!("S6M|{name}|{} seeds, red {}: {:?}", seen.len(), reds.len(), reds.iter().take(8).collect::<Vec<_>>());
    let mut by: BTreeMap<String, Vec<S6Row>> = BTreeMap::new();
    for row in seen.into_iter().flat_map(|(_, rows)| rows) {
        by.entry(row.class.clone()).or_default().push(row);
    }
    for (class, rows) in by {
        let asked: Vec<&S6Row> = rows.iter().filter(|r| r.asked.is_some()).collect();
        let done: Vec<&&S6Row> = asked.iter().filter(|r| r.committed.is_some()).collect();
        let never: Vec<&&S6Row> = asked.iter().filter(|r| r.committed.is_none()).collect();
        println!("S6M|{name}|{class}|ranges {} asked {} never {} (never led {})", rows.len(), asked.len(), never.len(), never.iter().filter(|r| r.led.is_none()).count());
        println!("S6M|{name}|{class}|from the heal, ms|{}", of(done.iter().filter_map(|r| r.committed).collect()));
        println!("S6M|{name}|{class}|from the first ask, ms|{}", of(done.iter().filter_map(|r| Some(r.committed?.saturating_sub(r.asked?))).collect()));
        println!("S6M|{name}|{class}|to a leader, ms|{}|offices after the heal: most {}", of(rows.iter().filter_map(|r| r.led).collect()), rows.iter().map(|r| r.offices).max().unwrap_or(0));
        let mut slow = asked.clone();
        slow.sort_by_key(|r| std::cmp::Reverse(r.committed.unwrap_or(r.left + Duration::from_secs(9))));
        println!("S6M|{name}|{class}|slowest|{:?}", slow.iter().take(6).map(|r| (r.seed, r.range, r.asked.map(|d| d.as_millis()), r.committed.map(|d| d.as_millis()), r.offices)).collect::<Vec<_>>());
        println!("S6M|{name}|{class}|never|{:?}", never.iter().take(24).map(|r| (r.seed, r.range, r.asked.map(|d| d.as_millis()), r.left.as_millis())).collect::<Vec<_>>());
    }
}

static WAY: [std::sync::atomic::AtomicU64; 8] = [const { std::sync::atomic::AtomicU64::new(0) }; 8];

fn way_count(records: &[ananke_env::sim::TraceRecord]) {
    use ananke_env::TraceEvent as E;
    use std::sync::atomic::Ordering::Relaxed;
    let mut asked = std::collections::BTreeSet::new();
    let mut n = [0u64; 8];
    for r in records {
        match &r.event {
            E::MessageSent { payload, .. } => {
                if let Ok(read) = ananke_shard::client::CollectionRead::decode(payload.clone()) {
                    if matches!(read.request.command, ananke_raft::apply::Command::Lookup { .. }) {
                        asked.insert((read.request.client, read.request.seq));
                    } else {
                        n[1] += 1;
                    }
                }
            }
            E::RangeCollectionAnswered { .. } => n[2] += 1,
            E::RangeCollectionRefused { .. } => n[3] += 1,
            E::RangeRemoved { .. } => n[4] += 1,
            E::RaftSnapshotStartOver { reason: ananke_env::StartOver::Overlaps, .. } => n[5] += 1,
            E::MessageSent { .. } => {}
            _ => {}
        }
    }
    n[0] = asked.len() as u64;
    n[6] = 1;
    for (i, n) in n.iter().enumerate() {
        WAY[i].fetch_add(*n, Relaxed);
    }
}

fn way_print(name: &str) {
    let n: Vec<u64> = WAY.iter().map(|n| n.load(std::sync::atomic::Ordering::Relaxed)).collect();
    println!("WAYC|{name}|runs {} questions {} second-frames {} answered {} refused {} removed {} overlaps {}", n[6], n[0], n[1], n[2], n[3], n[4], n[5]);
}
