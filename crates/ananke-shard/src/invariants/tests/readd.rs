//! The re-add window (Q26) on records written by hand. Range 6 is the range throughout, node 1 the
//! server that leads it in term 5, and node 4 the node that collected its replica, of
//! incarnation 9 ([`removed`]).
// D-NNN: a change whose new server is silent is given up.

use super::*;

/// What the window says of a leader that has `voters` in force, sees `seen` in its term, and
/// matches node 4 on the collected incarnation then.
fn matches_node_4_after(voters: &[u64], seen: &[TraceRecord]) -> Result<(), String> {
    let configured = TraceEvent::RaftConfig {
        server: 1,
        range: 6,
        index: 8,
        old: voters.to_vec(),
        new: Vec::new(),
        joint: false,
        learners: Vec::new(),
    };
    let leads = TraceEvent::RaftLeader {
        server: 1,
        range: 6,
        term: 5,
        last_index: 8,
    };
    let matched = TraceEvent::RaftMatchStarted {
        range: 6,
        follower: 4,
        incarnation: 9,
        matched: 8,
    };
    let mut window = ReaddWindow::default();
    window.push(&removed(4, 6));
    window.push(&record(1, configured));
    window.push(&record(1, leads));
    seen.iter().for_each(|record| window.push(record));
    window.push(&record(1, matched));
    assert_eq!(window.first_delayed().is_some(), window.verdict().is_err());
    window.verdict()
}

/// A leader that adds node 4 back follows it from the acceptance on, and one that gives the change
/// up does so no more. It goes on with the servers of its configuration. And a give-up that is not
/// its own, but another server's, another range's or another term's, changes nothing for it.
#[test]
fn a_leader_that_gives_its_change_up_follows_only_its_configuration() {
    let accepted = |voters: &[u64]| {
        let voters = voters.to_vec();
        let (range, applied, term) = (6, 8, 5);
        record(
            1,
            TraceEvent::RaftChangeAccepted {
                range,
                voters,
                applied,
                term,
            },
        )
    };
    let given_up = |server: u64, range: u64, term: u64, silent: u64| {
        let voters = vec![1, 2, silent];
        record(
            server,
            TraceEvent::RaftChangeGivenUp {
                range,
                voters,
                silent,
                term,
            },
        )
    };
    let (without, with) = ([1, 2, 3], [1, 2, 4]);
    let adds_it = || accepted(&with);

    assert_eq!(matches_node_4_after(&without, &[]), Ok(()));
    let said = matches_node_4_after(&without, &[adds_it()]).expect_err("it follows node 4");
    assert!(
        said.contains("matched node 4 on collected incarnation 9"),
        "{said}"
    );
    let ended = [adds_it(), given_up(1, 6, 5, 4)];
    assert_eq!(matches_node_4_after(&without, &ended), Ok(()));
    let again = [adds_it(), given_up(1, 6, 5, 4), adds_it()];
    matches_node_4_after(&without, &again).expect_err("it accepted the same change again");

    for (server, range, term) in [(2, 6, 5), (1, 7, 5), (1, 6, 4)] {
        let not_its_own = [adds_it(), given_up(server, range, term, 4)];
        matches_node_4_after(&without, &not_its_own).expect_err("its change is open");
    }
    let of_another = [accepted(&[1, 2, 5]), given_up(1, 6, 5, 5)];
    matches_node_4_after(&with, &of_another).expect_err("its configuration names node 4");
}
