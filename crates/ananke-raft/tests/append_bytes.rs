//! An append is cut by its bytes as well as by the number of its entries, and what can never travel in an
//! append of its own gets into no log (RAFT.md §1). Cores alone, on a wire that loses, repeats and delays.
// D-329

use std::collections::BTreeMap;

use ananke_raft::core::{
    ENTRY_COST, Input, MAX_COMMAND_LEN, Output, Raft, RaftConfig, Role, Variant, Variants,
};
use ananke_raft::types::{Configuration, Entry, Payload, ServerId};
use ananke_raft::{Frame, Message};
use bytes::Bytes;

/// How many runs each test makes.
const RUNS: u64 = 150;

/// Random numbers that are the same in each run (splitmix64).
struct Draw(u64);

impl Draw {
    fn below(&mut self, end: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (z ^ (z >> 31)) % end
    }
}

/// What an entry counts for, by the text of [`RaftConfig::max_append_bytes`].
fn counts(entry: &Entry) -> u64 {
    match &entry.payload {
        Payload::Command(command) => ENTRY_COST + command.len() as u64,
        Payload::Noop | Payload::Config(_) => ENTRY_COST,
    }
}

/// What the appends of a run were like.
#[derive(Default)]
struct Seen {
    /// Those that ended since the next entry did not fit, and since they had `max_batch` entries.
    by_bytes: u64,
    by_count: u64,
    /// Those whose one entry is above the bound by itself.
    alone: u64,
    /// The messages that the wire lost, and those that came twice.
    lost: u64,
    twice: u64,
}

struct Group {
    config: RaftConfig,
    servers: BTreeMap<u64, Raft>,
    wire: Vec<(u64, u64, Message)>,
    now: u64,
    seen: Seen,
}

impl Group {
    fn new(config: &RaftConfig, seed: u64) -> Self {
        let voters = Configuration::of(&[ServerId(1), ServerId(2), ServerId(3)]);
        let core = |id| Raft::new(ServerId(id), voters.clone(), config.clone(), seed + id);
        Self {
            config: config.clone(),
            servers: (1..=3).map(|id| (id, core(id))).collect(),
            wire: Vec::new(),
            now: 0,
            seen: Seen::default(),
        }
    }

    /// Steps `id`, puts what it sends on the wire, and tells it what it has applied.
    fn step(&mut self, id: u64, input: Input) -> Result<(), String> {
        let mut inputs = vec![input];
        while let Some(input) = inputs.pop() {
            for output in self.servers.get_mut(&id).expect("a server").step(input) {
                match output {
                    Output::Send { to, message } => {
                        self.judge(id, &message)?;
                        self.wire.push((id, to.0, message));
                    }
                    Output::Apply { through } => inputs.push(Input::Applied(through)),
                    _ => {}
                }
            }
        }
        Ok(())
    }

    /// Whether an append is a piece of its sender's log, within the bound, and as long as it can be.
    fn judge(&mut self, id: u64, message: &Message) -> Result<(), String> {
        let Message::AppendEntries {
            prev_index,
            entries,
            ..
        } = message
        else {
            return Ok(());
        };
        let log = self.servers[&id].log();
        let first = usize::try_from(*prev_index).expect("small");
        let behind = first + entries.len();
        if entries.is_empty() {
            return Ok(());
        }
        if log[first..behind] != entries[..] {
            return Err(format!("an append behind {first} is no piece of the log"));
        }
        let bytes: u64 = entries.iter().map(counts).sum();
        let (bound, most) = (self.config.max_append_bytes, self.config.max_batch);
        if entries.len() > most {
            return Err(format!("an append has {} entries", entries.len()));
        }
        if entries.len() > 1 && bytes > bound {
            let n = entries.len();
            return Err(format!(
                "an append of {n} entries counts {bytes} bytes of {bound}"
            ));
        }
        self.seen.alone += u64::from(bytes > bound);
        self.seen.by_count += u64::from(entries.len() == most);
        if entries.len() < most
            && let Some(next) = log.get(behind)
        {
            if bytes + counts(next) <= bound {
                let n = entries.len();
                return Err(format!(
                    "an append of {n} entries ends before one that fits"
                ));
            }
            self.seen.by_bytes += 1;
        }
        Ok(())
    }

    /// Takes one message off the wire, whichever comes first, and gives it to its receiver.
    fn deliver(&mut self, draw: &mut Draw, loses: bool) -> Result<(), String> {
        if self.wire.is_empty() {
            return Ok(());
        }
        let at = draw.below(self.wire.len() as u64) as usize;
        let (from, to, message) = self.wire[at].clone();
        let luck = if loses { draw.below(10) } else { 9 };
        if luck == 0 {
            self.seen.twice += 1;
        } else {
            self.wire.remove(at);
        }
        if luck == 1 || luck == 2 {
            self.seen.lost += 1;
            return Ok(());
        }
        self.now += 1_000_000;
        let (from, now) = (ServerId(from), self.now);
        self.step(to, Input::Message { from, message, now })
    }

    fn leader(&self) -> Option<u64> {
        let leads = |(_, core): &(&u64, &Raft)| core.role() == Role::Leader;
        let newest = self
            .servers
            .iter()
            .filter(leads)
            .max_by_key(|(_, core)| core.term());
        newest.map(|(id, _)| *id)
    }
}

/// One run: a leader gets commands of any size while the wire loses and repeats messages. Then the wire
/// does neither, and all three logs have to become the same one.
fn run(seed: u64, variants: Variants) -> Result<Seen, String> {
    let mut draw = Draw(seed);
    // In two of three runs most commands are short, so an append is full by its entries first.
    let short = !seed.is_multiple_of(3);
    let bound = if short { 3_000 } else { 300 } + draw.below(4_000);
    let config = RaftConfig {
        max_batch: 2 + draw.below(12) as usize,
        max_inflight: 1 + draw.below(8) as usize,
        max_append_bytes: bound,
        variants,
        ..RaftConfig::default()
    };
    let mut group = Group::new(&config, seed);
    for turn in 0..1_500 {
        match draw.below(12) {
            0..=2 => {
                let id = 1 + draw.below(3);
                group.step(id, Input::Tick)?;
            }
            3..=5 => {
                let len = match draw.below(if short { 12 } else { 4 }) {
                    0 | 4.. => draw.below(64),
                    // At the bound alone, one byte below it and one above.
                    1 => bound - ENTRY_COST - 1 + draw.below(3),
                    _ => draw.below(bound * 5 / 4),
                };
                if let Some(leader) = group.leader()
                    && turn < 1_200
                {
                    let command = Bytes::from(vec![turn as u8; len as usize]);
                    group.step(leader, Input::Propose(command))?;
                }
            }
            _ => group.deliver(&mut draw, true)?,
        }
    }
    for _ in 0..2_000 {
        for id in 1..=3 {
            group.step(id, Input::Tick)?;
        }
        while !group.wire.is_empty() {
            group.deliver(&mut draw, false)?;
        }
        let logs: Vec<&[Entry]> = group.servers.values().map(Raft::log).collect();
        let last = group.servers[&1].last_index();
        let same = logs.iter().all(|log| *log == logs[0]);
        if same && last > 0 && group.servers.values().all(|core| core.commit() == last) {
            let whole = (1..)
                .zip(logs[0])
                .all(|(index, entry)| index == entry.index);
            return whole
                .then_some(group.seen)
                .ok_or("a log has a gap".to_owned());
        }
    }
    Err("the logs never became the same".to_owned())
}

/// For entries of any size an append keeps the bound or has one entry, and has as many as fit. What is sent
/// is the log without a gap, whatever is lost or comes twice. The leader of before, which counts entries
/// alone, makes an append above the bound in each run.
#[test]
fn an_append_keeps_the_bound_and_has_as_many_entries_as_fit() {
    let mut all = Seen::default();
    for seed in 0..RUNS {
        let seen =
            run(seed, Variants::correct()).unwrap_or_else(|why| panic!("seed {seed}: {why}"));
        all.by_bytes += u64::from(seen.by_bytes > 0);
        all.by_count += u64::from(seen.by_count > 0);
        all.alone += u64::from(seen.alone > 0);
        all.lost += u64::from(seen.lost > 0);
        all.twice += u64::from(seen.twice > 0);
        let broken = run(seed, Variant::AppendCutByCount.into());
        let why = broken.err().unwrap_or_default();
        assert!(
            why.starts_with("an append of ") && why.contains(" entries counts "),
            "{seed}: {why}"
        );
    }
    println!(
        "of {RUNS} runs: {} with an append cut by its bytes, {} by its entries, {} with an entry above the \
         bound, {} with a loss, {} with a copy",
        all.by_bytes, all.by_count, all.alone, all.lost, all.twice
    );
    for seen in [all.by_bytes, all.by_count, all.alone, all.lost, all.twice] {
        assert!(seen >= RUNS / 2, "the runs do not show enough");
    }
}

/// A server that leads a group of three, with what `config` says.
fn leader(config: &RaftConfig) -> Group {
    let mut group = Group::new(config, 7);
    let mut draw = Draw(7);
    while group.leader() != Some(1) || !group.wire.is_empty() {
        group
            .step(1, Input::Tick)
            .expect("an append within its bounds");
        while !group.wire.is_empty() {
            group
                .deliver(&mut draw, false)
                .expect("an append within its bounds");
        }
        assert!(group.now < 1_000_000_000, "server 1 leads");
    }
    group
}

/// The longest command that the core takes travels in an append of its own, with room in the frame for what
/// the host puts around it. One byte more is refused by every server, and so is a change whose joint entry
/// could be too long. Nothing of it gets into the log.
#[test]
fn what_can_never_travel_is_refused_before_it_is_in_the_log() {
    let mut group = leader(&RaftConfig::default());
    let refused = |group: &mut Group, id: u64, input: Input| {
        let core = group.servers.get_mut(&id).expect("a server");
        let before = core.last_index();
        let outputs = core.step(input);
        assert_eq!(
            core.last_index(),
            before,
            "nothing of it is in the log of {id}"
        );
        outputs == [Output::TooLarge]
    };
    let long = Bytes::from(vec![7; MAX_COMMAND_LEN + 1]);
    for id in 1..=3 {
        assert!(
            refused(&mut group, id, Input::Propose(long.clone())),
            "server {id}"
        );
    }
    let many = |servers: u64| Input::Change((1..=servers).map(ServerId).collect());
    let most = (MAX_COMMAND_LEN / 1024) as u64;
    assert!(
        refused(&mut group, 1, many(most)),
        "a change to {most} servers"
    );

    let fits = long.slice(1..);
    group
        .step(1, Input::Propose(fits))
        .expect("an append within its bounds");
    let sent = group
        .wire
        .iter()
        .filter_map(|(_, _, message)| match message {
            Message::AppendEntries { entries, .. } => Some((entries.len(), message.clone())),
            _ => None,
        });
    let sent: Vec<(usize, Message)> = sent.collect();
    assert_eq!(sent.len(), 2, "one append to each follower");
    for (entries, message) in sent {
        let from = ServerId(1);
        let len = Frame { from, message }.encode().len();
        assert_eq!(
            (entries, len),
            (1, MAX_COMMAND_LEN + 74),
            "alone in its frame"
        );
    }
}

/// An entry that is in a log already travels whatever its length is: an earlier version may have taken it.
#[test]
fn an_entry_of_an_earlier_version_is_sent_alone() {
    let config = RaftConfig {
        max_append_bytes: 1_000,
        max_command: 2_000,
        ..RaftConfig::default()
    };
    let mut group = leader(&config);
    let entry = |index, len| Entry {
        term: 1,
        index,
        payload: Payload::Command(Bytes::from(vec![index as u8; len])),
    };
    let log = vec![entry(1, 10), entry(2, 5_000), entry(3, 10), entry(4, 10)];
    let voters = Configuration::of(&[ServerId(1), ServerId(2), ServerId(3)]);
    let old = Raft::restore(
        ServerId(1),
        voters.clone(),
        config.clone(),
        9,
        1,
        None,
        log.clone(),
    );
    group.servers.insert(1, old);
    for id in 2..=3 {
        let new = Raft::new(ServerId(id), voters.clone(), config.clone(), 9 + id);
        group.servers.insert(id, new);
    }
    let mut draw = Draw(9);
    for _ in 0..400 {
        group
            .step(1, Input::Tick)
            .expect("an append within its bounds");
        while !group.wire.is_empty() {
            group
                .deliver(&mut draw, false)
                .expect("an append within its bounds");
        }
    }
    assert!(group.seen.alone >= 2, "sent alone to each follower");
    for id in 1..=3 {
        let core = &group.servers[&id];
        assert_eq!(core.log()[..4], log[..], "server {id} has it");
        assert!(core.commit() >= 4, "server {id} knows it committed");
    }
}
