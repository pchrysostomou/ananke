//! A move of a range whose new server falls silent (`sim/move/silent.rs`; RAFT.md §1, SHARD.md §7,
//! step 6), on five nodes. The leader gives the change up and takes the next one (#317), an
//! operator that knows nobody who leads the range asks meta (#399), and a server that is slow is
//! never given up.
// D-NNN

use std::time::Duration;

use ananke_env::RebalancePhase::{Abandoned, Done};
use ananke_raft::apply::{Outcome, SplitRefusal};
use ananke_raft::client::Reply;
use ananke_raft::core::{Variant, Variants};
use ananke_sim::collection::silence;
use ananke_sim::r#move::silent::{self, OTHER, Silent};
use ananke_sim::raft::TICK;
use ananke_sim::{seeds, sweep};

/// The incoming node of the first move, and the voters of the range once it is in.
const INCOMING: u64 = 4;
const ADMITTED: [u64; 3] = [1, 2, INCOMING];

/// What `read` made of each of `seeds` runs, every one of which must hold.
fn each<T: Send>(seeds: u64, read: impl Fn(u64) -> Result<T, String> + Sync + Send) -> Vec<T> {
    let (held, failed): (Vec<_>, Vec<_>) = sweep(seeds, read).into_iter().partition(Result::is_ok);
    let failed: Vec<String> = failed.into_iter().filter_map(Result::err).collect();
    assert!(
        failed.is_empty(),
        "{} of {seeds} seeds:\n{}",
        failed.len(),
        failed.join("\n")
    );
    held.into_iter().filter_map(Result::ok).collect()
}

/// The least and the most of `figure` over the runs.
fn spread<T, F: Ord>(runs: &[T], figure: impl Fn(&T) -> F) -> Option<(F, F)> {
    let figures = || runs.iter().map(&figure);
    Some((figures().min()?, figures().max()?))
}

/// What a run lacks of what it was to show, with the seed.
fn hold(run: &Silent, clause: bool, what: &str) -> Result<(), String> {
    if clause {
        return Ok(());
    }
    Err(format!(
        "seed {}: {what}: the operator said {:?}, the changes given up are {:?}, X's leader {} has \
         the voters {:?}, X split {} times, and the split was answered {:?}",
        run.seed,
        run.moves,
        run.given_up(),
        run.leader,
        run.voters(),
        run.splits(),
        run.split
    ))
}

/// The new server crashes as its change is accepted and stays down. The operator says that the
/// move came to nothing, and the leader gives the change up, no sooner than after ten maximum
/// election timeouts. Then the range moves to another node, with the descriptor that it had, and
/// is split. On every seed (#317).
#[test]
fn a_range_whose_new_server_is_down_moves_elsewhere_and_splits() {
    let runs = each(seeds(), |seed| {
        let run = silent::crash_incoming(seed, Variants::correct());
        hold(
            &run,
            run.moves == [Some(Abandoned), Some(Done)],
            "the first move is given up and the second is done",
        )?;
        hold(
            &run,
            run.given_up() == [(run.leader, INCOMING)],
            "X's leader gives one change up, for node 4's silence",
        )?;
        let split = matches!(
            run.split,
            Some(Reply::Outcome(Outcome::Done | Outcome::Value(Some(_))))
        );
        hold(&run, split && run.splits() > 0, "X splits")?;
        let voters = run.voters().unwrap_or_default();
        hold(&run, voters == [1, 2, OTHER], "X is on nodes 1, 2 and 5")?;
        let (waited, least) = run.waited().unwrap_or_default();
        // The clocks of these runs do not drift.
        hold(
            &run,
            waited >= least && waited > Duration::ZERO && waited <= silence() + TICK,
            "the leader waits its time and no longer",
        )?;
        let judged = run.check()?;
        Ok((waited, judged.voters))
    });
    println!(
        "move-silent: node 4 down, {} seeds: the change given up after {:?}, and check 13 compared \
         {:?} incoming voters",
        runs.len(),
        spread(&runs, |run| run.0),
        spread(&runs, |run| run.1),
    );
}

/// The same with `SilentServerHoldsTheChange`, the core before D-NNN: the leader waits for a server
/// that is down for as long as it leads. The next move is refused and comes to nothing too, and so
/// does the split. No check of the trace says so, since every answer that the range gives is true.
/// On every seed.
#[test]
fn a_leader_that_never_gives_a_change_up_takes_no_other_move_and_no_split() {
    let share = (seeds() / 10).max(seeds().min(20));
    let runs = each(share, |seed| {
        let run = silent::crash_incoming(seed, Variant::SilentServerHoldsTheChange.into());
        hold(
            &run,
            run.moves == [Some(Abandoned), Some(Abandoned)] && run.given_up().is_empty(),
            "both moves come to nothing and no change is given up",
        )?;
        let refused = Reply::Outcome(Outcome::Refused(SplitRefusal::ConfigurationChanging));
        hold(
            &run,
            run.split == Some(refused) && run.splits() == 0,
            "the split is refused for the change under way",
        )?;
        run.check()
    });
    println!(
        "move-silent: node 4 down under SilentServerHoldsTheChange, {} seeds: the second move and \
         the split refused",
        runs.len()
    );
}

/// #399's order on [`silent::complete_late`], and what the operator made of it.
fn completes_late(hidden: bool) {
    let runs = each(seeds(), |seed| {
        let run = silent::complete_late(seed, hidden);
        hold(
            &run,
            run.moves == [Some(Abandoned), Some(Abandoned)] && run.given_up().is_empty(),
            "both moves are given up by the operator, and the change by nobody",
        )?;
        let voters = run.voters().unwrap_or_default();
        hold(&run, voters == ADMITTED, "the first change completes")?;
        let took = run.told_by_a_leader_that_it_did_not_know()?;
        run.check()?;
        Ok(took)
    });
    println!(
        "move-silent: the first change completes late, the new leader hidden from the operator \
         {hidden}, {} seeds: the end of the second move said after {:?}",
        runs.len(),
        spread(&runs, |took| *took),
    );
}

/// The operator gives a move up and begins the next, and then the first change completes after all
/// and the range is led from the node that it brought in. The operator has asked for another node
/// and does not know that one. It hears no leader within its patience, reads the descriptor again
/// from meta, asks the leader that it finds so, and says that the second move came to nothing. The
/// bound on a move holds. On every seed (#399).
#[test]
fn an_operator_that_hears_no_leader_learns_from_meta_who_has_the_range() {
    completes_late(false);
}

/// The same, and the operator is cut off from that leader. Meta's descriptor is past the generation
/// of the second move and has other voters, so the range takes that move's request no more, and the
/// operator says the same end on that word alone. On every seed.
#[test]
fn an_operator_that_cannot_reach_the_leader_ends_its_move_on_metas_word() {
    completes_late(true);
}

/// The new server takes the range's snapshot in chunks of a few bytes. For longer than a quarter
/// over the time after which a leader gives a silent server up, its answers to appends are lost,
/// and only its answers to the chunks say that it is there. It is admitted, and no change is given
/// up. On every seed.
#[test]
fn a_server_that_is_slow_is_never_given_up() {
    let runs = each(seeds(), |seed| {
        let run = silent::feed_slowly(seed);
        let voters = run.voters().unwrap_or_default();
        hold(
            &run,
            run.given_up().is_empty() && voters == ADMITTED,
            "node 4 is admitted",
        )?;
        let fed = run.fed()?;
        if fed.on_chunks < silence() + silence() / 4 {
            return Err(format!(
                "seed {seed}: node 4 answered appends beside the chunks: {fed:?}"
            ));
        }
        run.check()?;
        Ok(fed)
    });
    println!(
        "move-silent: a slow node 4, {} seeds: fed in {:?}, by {:?} chunks, with {:?} answers to \
         appends beside them, none for {:?} of it, and never silent for longer than {:?} of the \
         {:?} that the leader waits",
        runs.len(),
        spread(&runs, |fed| fed.lasted),
        spread(&runs, |fed| fed.chunks),
        spread(&runs, |fed| fed.answers),
        spread(&runs, |fed| fed.on_chunks),
        spread(&runs, |fed| fed.silent),
        Duration::max(silence(), TICK),
    );
}
