// Trial only, never merged: what a trace says of each transfer of a lead, and of each stretch
// in which a range had no leader (#349, #353).

/// How long after a transfer its outcome is read, as D-180's runs wait before they ask again.
const WINDOW: Duration = Duration::from_millis(500);

/// Why a range lost its leader.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Gone {
    /// Its node crashed.
    Crash,
    /// Check quorum took it out of office.
    NoQuorum,
    /// It had asked another server to lead in the half second before.
    Transfer,
    /// It heard of a newer term.
    NewerTerm,
    /// It left office in its own term: a committed configuration without it.
    LeftOut,
}

/// One stretch without a leader.
#[derive(Clone, Copy, Debug)]
struct Stretch {
    why: Gone,
    long: Duration,
    /// Whether the server that led before leads again after it.
    same: bool,
}

struct Asked {
    range: u64,
    at: Instant,
    from: u64,
    to: u64,
    elected: Vec<u64>,
}

#[derive(Default)]
struct Told {
    /// Transfers by outcome, and the first few of each that did not hold.
    transfers: BTreeMap<&'static str, u64>,
    stretches: Vec<Stretch>,
    elections: u64,
}

fn told(records: &[TraceRecord]) -> Told {
    let mut out = Told::default();
    let mut leads: BTreeMap<u64, (u64, u64)> = BTreeMap::new();
    let mut none: BTreeMap<u64, (Instant, Gone)> = BTreeMap::new();
    let mut asked: Vec<Asked> = Vec::new();
    for record in records {
        let at = record.at;
        match &record.event {
            TraceEvent::RaftTransfer {
                server, range, to, ..
            } => asked.push(Asked {
                range: *range,
                at,
                from: *server,
                to: *to,
                elected: Vec::new(),
            }),
            TraceEvent::RaftLeader {
                server,
                range,
                term,
                ..
            } => {
                out.elections += 1;
                let before = leads.get(range).copied();
                if before.is_none_or(|(_, led)| *term > led) {
                    if let Some((since, why)) = none.remove(range) {
                        out.stretches.push(Stretch {
                            why,
                            long: at.duration_since(since),
                            same: before.is_some_and(|(who, _)| who == *server),
                        });
                    }
                    leads.insert(*range, (*server, *term));
                }
                for one in &mut asked {
                    if one.range == *range && at.duration_since(one.at) <= WINDOW {
                        one.elected.push(*server);
                    }
                }
            }
            TraceEvent::RaftQuorumLost {
                server,
                range,
                term,
                ..
            } => {
                if leads.get(range) == Some(&(*server, *term)) {
                    let since = none.get(range).map_or(at, |(since, _)| *since);
                    none.insert(*range, (since, Gone::NoQuorum));
                }
            }
            TraceEvent::RaftTerm {
                server,
                range,
                term,
                role,
                ..
            } => {
                if *role != "leader"
                    && let Some(&(who, led)) = leads.get(range)
                    && who == *server
                    && !none.contains_key(range)
                {
                    let handed = asked.iter().any(|one| {
                        (one.range, one.from) == (*range, *server)
                            && at.duration_since(one.at) <= WINDOW
                    });
                    let why = if handed {
                        Gone::Transfer
                    } else if *term > led {
                        Gone::NewerTerm
                    } else {
                        Gone::LeftOut
                    };
                    none.insert(*range, (at, why));
                }
            }
            TraceEvent::NodeCrashed { node } => {
                let server = u64::from(node.get());
                for (range, (who, _)) in &leads {
                    if *who == server && !none.contains_key(range) {
                        none.insert(*range, (at, Gone::Crash));
                    }
                }
            }
            _ => {}
        }
    }
    for one in &asked {
        let what = match one.elected.first() {
            None => "nobody elected in time",
            Some(first) if *first == one.to => {
                if one.elected.iter().all(|who| *who == one.to) {
                    "held"
                } else {
                    "held, then lost in time"
                }
            }
            Some(first) if *first == one.from => "taken back by the old leader",
            Some(_) => "another server elected",
        };
        *out.transfers.entry(what).or_default() += 1;
    }
    out
}

fn ms(long: Duration) -> f64 {
    long.as_secs_f64() * 1_000.0
}

/// Prints what `runs` said, over all of them.
fn tell(name: &str, runs: &[Told]) {
    let mut transfers: BTreeMap<&'static str, u64> = BTreeMap::new();
    for run in runs {
        for (what, n) in &run.transfers {
            *transfers.entry(what).or_default() += n;
        }
    }
    println!(
        "told {name}: {} runs, {} elections; transfers {}: {transfers:?}",
        runs.len(),
        runs.iter().map(|run| run.elections).sum::<u64>(),
        transfers.values().sum::<u64>(),
    );
    for why in [
        Gone::Crash,
        Gone::NoQuorum,
        Gone::Transfer,
        Gone::NewerTerm,
        Gone::LeftOut,
    ] {
        let of: Vec<Stretch> = runs
            .iter()
            .flat_map(|run| &run.stretches)
            .filter(|stretch| stretch.why == why)
            .copied()
            .collect();
        if of.is_empty() {
            continue;
        }
        let mut long: Vec<Duration> = of.iter().map(|stretch| stretch.long).collect();
        long.sort_unstable();
        let at = |part: usize| ms(long[(long.len() * part / 1_000).min(long.len() - 1)]);
        let mean = ms(long.iter().sum::<Duration>()) / long.len() as f64;
        println!(
            "told {name}: no leader after {why:?}: {} stretches, mean {mean:.1} ms, half within \
             {:.1}, 9 of 10 within {:.1}, 99 of 100 within {:.1}, longest {:.1}; the same server \
             led again after {}",
            long.len(),
            at(500),
            at(900),
            at(990),
            at(1_000),
            of.iter().filter(|stretch| stretch.same).count(),
        );
    }
}
