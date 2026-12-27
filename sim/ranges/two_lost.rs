//! Two of the three first nodes lose their stores one after the other, and the third still leads
//! every range (SHARD.md §7; #44, D-NNN). What a node gets back after such a loss confirms no read
//! (D-035), so range 0's leader can confirm none for good (D-129), and a node learns the address of
//! one that joined later from range 0 alone. A range is to have one of its two lost replicas replaced
//! on a node that its leader has sent nothing yet.

use std::fmt::Write as _;

use super::fixture;
use super::placeholder::{HOLDER, LEADER as JOINED, Run, sound};
use super::*;

const RANGE: u64 = FIRST_RANGE;
/// The first node that keeps its store.
const STAYS: u64 = 1;
/// A node that is registered and then told to go.
const GOES: u64 = HOLDER;
/// A node of which range 0 has no record.
const UNKNOWN: u64 = 6;
/// How long a node that crashed is away.
const DOWN: Duration = Duration::from_millis(500);
/// How long a question may take. One that is refused gets no answer at all.
const ANSWERED: Duration = Duration::from_millis(500);
/// The client ids under which node 9 would ask where another node is, from its `meta` task: for the
/// first frame to it, and before it takes it into a range (`lookup_client` and `joining_client`).
const NODES_ASK: [u64; 2] = [(3 << 62) | 9, (7 << 61) | 9];
/// The client id of an operator.
const OPERATOR: u64 = 81;

/// Hands `range` over to `STAYS`, and again where a hand-over did not hold.
fn led_by_the_one_that_stays(run: &mut Run, range: u64) -> Result<(), String> {
    for _ in 0..10 {
        if raft::leader_of_range(&run.cluster.sim, range) == STAYS {
            return Ok(());
        }
        run.done(range, Command::Transfer { to: STAYS })?;
        run.sim().run_for(DOWN);
    }
    run.not_built(format!("node {STAYS} does not lead range {range}"))
}

/// Has `STAYS` asked for one voter of the first user range on a node that it does not know, after the
/// other two have lost their stores. Gives the time from the request until the range is on its new
/// voters.
///
/// Then range 0's leader is asked what else it might answer. Where a node is it tells every node that
/// asks, and says nothing of whether that node is to go. That it has no record of a node, which range
/// has a key, and an operator's question get no answer: each of them can have changed. Nor does a
/// voter of range 0 that does not lead it tell an address.
///
/// # Errors
///
/// The first clause that does not hold, with the seed.
// D-NNN
pub fn replaced(seed: u64) -> Result<Duration, String> {
    let mut run = Run::of(seed, GOES, |_| {})?;
    let gone = fixture::remove(GOES, server_addr(GOES));
    run.done(ROOT_RANGE, gone)?;
    let every = ROOT_RANGE..FIRST_RANGE + RANGES;
    for range in every.clone() {
        led_by_the_one_that_stays(&mut run, range)?;
    }
    let mut wrong = String::new();
    let mut asks = |run: &mut Run, client, range, command: Command, to, wanted: Option<u64>| {
        let (_, answer) = run
            .cluster
            .send_as(client, range, command.clone(), server_addr(to));
        run.sim().run_for(ANSWERED);
        let answer = answer.lock().expect("the answer").take();
        let wanted = wanted.map(|node| {
            let address = server_addr(node).to_string();
            Reply::Outcome(Outcome::Value(Some(address.into())))
        });
        if answer != wanted {
            let _ = write!(
                wrong,
                "\nseed {seed}: client {client:#x} asked node {to} for {command:?}: {answer:?}, \
                 not {wanted:?}"
            );
        }
    };
    let where_is = |node| Command::LookupNode { node };
    asks(
        &mut run,
        NODES_ASK[0],
        ROOT_RANGE,
        where_is(JOINED),
        2,
        None,
    );

    for lost in [2, 3] {
        run.crash(lost);
        run.sim().run_for(DOWN);
        let from = run.restart(lost, true, |_| {});
        let mut waits: BTreeSet<u64> = every.clone().collect();
        run.until(from, "what a node got back counts for commits", |record| {
            if let TraceEvent::RaftReseedSettled { server, range, .. } = record.event
                && server == lost
            {
                waits.remove(&range);
            }
            waits.is_empty()
        })?;
    }
    let from = run.sim().trace_len();
    let asked = run.sim().now();
    run.change(RANGE, [STAYS, 3, JOINED])?;
    let took = run.sim().now().duration_since(asked);
    let since = run.sim().trace_from(from);
    let of_node_1 = |event: &TraceEvent| {
        matches!(
            event,
            TraceEvent::FrameUnrouted {
                server: STAYS,
                to: JOINED,
                ..
            }
        )
    };
    if !since.iter().any(|record| of_node_1(&record.event)) {
        return run.not_built("node 1 knew where node 4 is");
    }
    let refused = |event: &TraceEvent| {
        matches!(
            event,
            TraceEvent::RaftReadRefused {
                server: STAYS,
                range: ROOT_RANGE,
                ..
            }
        )
    };
    if !since.iter().any(|record| refused(&record.event)) {
        return run.not_built("range 0 refused no read");
    }

    let key = Bytes::from_static(b"k0");
    let which = || Command::Lookup { key: key.clone() };
    for client in NODES_ASK {
        for (node, wanted) in [(JOINED, Some(JOINED)), (GOES, Some(GOES)), (UNKNOWN, None)] {
            asks(&mut run, client, ROOT_RANGE, where_is(node), STAYS, wanted);
        }
        asks(&mut run, client, META_RANGE, which(), STAYS, None);
    }
    asks(
        &mut run,
        OPERATOR,
        ROOT_RANGE,
        where_is(JOINED),
        STAYS,
        None,
    );
    asks(&mut run, OPERATOR, META_RANGE, which(), STAYS, None);
    if !wrong.is_empty() {
        return Err(wrong);
    }
    sound(seed, &run.sim().trace(), 1)?;
    Ok(took)
}
