//! What keeps a client's write from taking effect twice around a split (SHARD.md §3; #327).
//!
//! The network can bring a request late, or twice. So a write that was sent once can reach a
//! replica again after its range has been split. That replica no longer serves the key, and a
//! refusal is true of the copy and says nothing of the delivery before it. A client that believes
//! the refusal writes again under a new number, and the write takes effect in both halves.
//!
//! Three rules close this, and each is a function here. The server and the simulator's client call
//! them, and the module's `model` runs them against every order of events:
//!
//! 1. [`may_stand`], the server's: a replica reads its own record of a write before its span. A
//!    copy of a write that it proposed gets the original's one answer or none, and no refusal.
//!    An entry that applied with no effect leaves the record, unless its refusal is final
//!    ([`is_final`]): the client goes again under the same number then, and would hear nothing.
//! 2. [`counts`], the client's: a refusal counts only if it comes from the server that the
//!    request's last send went to, and is about the range that this send named.
//! 3. [`Sends::all_went_to`], the client's: a write takes a new number only if every send of the
//!    old one went to the server that refused it. Another server can still have the write.
//!
//! What they leave open is what a record in one server's memory cannot tell another server, or the
//! same one after a restart. The decision's entry has the orders of events, and a record of the
//! clients' writes that travels with the range would close them (#21).
// D-249

use ananke_raft::apply::Command;
use ananke_raft::client::Reply;
use ananke_raft::types::{Index, Term};
use bytes::Bytes;

use crate::descriptor::RangeDescriptor;
use crate::range::RangeId;

#[cfg(test)]
mod model;

/// Whether `command` is a client's write of a key, whose copies [`may_stand`] is asked about. The
/// commands of an operator and of a node are not: whoever sends one asks again until the range says
/// that it is done, and a refusal of its copy costs a question and no second effect.
#[must_use]
pub fn is_write(command: &Command) -> bool {
    matches!(
        command,
        Command::Put { .. } | Command::Delete { .. } | Command::Cas { .. }
    )
}

/// Whether the entry that a replica proposed for a write, at `index` in `term`, may have taken
/// effect or may do so yet, for a replica whose range no longer has the write's key. `found` is the
/// term of the entry that its log holds at `index`, and `first` is the first index that the log
/// still holds.
///
/// - The log holds that entry: it has been applied, or may be.
/// - The log holds another entry there: a later leader has replaced it. A replica that has applied
///   a split knows that the split's entry is committed, and with it every entry before. So the entry
///   is gone for good, or it stood after the split, where it applies as nothing.
/// - The log starts after `index`: the entry was applied and dropped, or another was. The replica
///   cannot tell which, so the answer is yes.
/// - The log ends before `index`: a later leader has cut it off, as in the second case.
///
/// Both "no" need the split. Without one an entry above the commit can come back: a server that
/// still has it in its log can lead later, and commit it. [`is_gone`] is the question for that case.
/// In a range that has the key the "no" means only that a copy may be proposed again, which writes
/// nothing twice: an entry and the one that replaced it are never both committed.
#[must_use]
pub fn may_stand((index, term): (Index, Term), found: Option<Term>, first: Index) -> bool {
    match found {
        Some(found) => found == term,
        None => index < first,
    }
}

/// Whether the entry that a replica proposed for a write can never take effect, whatever the range
/// does next. That is known only at or below the replica's `commit`: what its log holds there is
/// what every log will hold. `found` and `first` are [`may_stand`]'s.
#[must_use]
pub fn is_gone(place: (Index, Term), found: Option<Term>, first: Index, commit: Index) -> bool {
    place.0 <= commit && !may_stand(place, found, first)
}

/// Where the entries are that one server proposed for one write: as a rule one entry. A copy is
/// proposed again once the log has another entry in the first one's place. But the first one can
/// commit after all, at a server that still has it, and the second is cut off then. So the server
/// remembers both.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Places {
    last: (Index, Term),
    before: Vec<(Index, Term)>,
}

impl Places {
    /// The place of a first proposal.
    #[must_use]
    pub const fn of(place: (Index, Term)) -> Self {
        Self {
            last: place,
            before: Vec::new(),
        }
    }

    /// The place of the last proposal.
    #[must_use]
    pub const fn last(&self) -> (Index, Term) {
        self.last
    }

    /// Notes that the write was proposed again, at `place`, by a replica that has committed up to
    /// `commit`. An older place at or below that is settled, and is forgotten.
    pub fn again(&mut self, place: (Index, Term), commit: Index) {
        self.before.push(self.last);
        self.before.retain(|old| old.0 > commit);
        self.last = place;
    }

    /// Whether `is` holds of one of the places.
    #[must_use]
    pub fn any(&self, is: impl Fn((Index, Term)) -> bool) -> bool {
        is(self.last) || self.before.iter().any(|place| is(*place))
    }

    /// Forgets the places that `gone` names. False if none is left.
    pub fn forget(&mut self, gone: impl Fn((Index, Term)) -> bool) -> bool {
        self.before.retain(|place| !gone(*place));
        if !gone(self.last) {
            return true;
        }
        let Some(place) = self.before.pop() else {
            return false;
        };
        self.last = place;
        true
    }
}

/// Whether a client takes `reply` for an answer to its request. An outcome counts from any server,
/// since a number names one request to one range. A refusal, or a "not the leader", counts only from
/// the server that the last send went to (`from_target`) and for the range that this send named
/// (`names_range`). From another server it speaks of an earlier send, or of a copy of one, and the
/// server that has the last send may be about to do the write.
#[must_use]
pub fn counts(reply: &Reply, from_target: bool, names_range: bool) -> bool {
    matches!(reply, Reply::Outcome(_)) || (from_target && names_range)
}

/// Whether a refusal is final: whether the server that sent it refuses every later copy of the
/// request too. `refusal` is the descriptors it carries, and the request named `range` at
/// `generation` for `key`. Only then may the client write again under a new number, and only if
/// every send of the old one went to that server ([`Sends::all_went_to`]).
///
/// The server asks it as well when it refuses a write at its apply, with the generation that this
/// request named, and keeps its record of the write only if the answer is yes. The client asks with
/// the highest generation that it has named, and what is final for that is final for every lower
/// one. So no record ends for a write whose client goes on under a new number.
///
/// It is final where the range has left the key behind, which the refusal shows in one of two ways:
/// its own descriptor is as new as the one that the request named and does not hold the key, or
/// another range holds the key at a newer generation, as after a split or a completed merge.
///
/// **The refusal of a range that is frozen for a merge is not final.** The range still holds the
/// key, and a freeze can end. The server keeps no record of the write that it refused, so it would
/// propose a copy that the network brings after the freeze, beside the write under the new number.
/// Where the same answer names the range that took this one in, the freeze ends no more, and it is
/// final. Neither is the refusal of a replica that lags behind the descriptor that the client went
/// by: it holds the key once it has caught up.
///
/// **A merge can give the range the key back** which a split had taken. It holds all the same: the
/// range refuses the requests from before the merge from then on ([`is_from_before`]), and that
/// refusal is final as well, though the range holds the key and also where it is frozen.
// D-267
#[must_use]
pub fn is_final(refusal: &[RangeDescriptor], range: RangeId, generation: u64, key: &[u8]) -> bool {
    refusal.iter().any(|held| {
        if held.range == range {
            held.generation >= generation
                && (!held.contains(key) || is_from_before(held, generation))
        } else {
            held.generation > generation && held.contains(key)
        }
    })
}

/// Whether the client goes back to the server that refused its write for now, and not on to the next
/// voter. It asks where [`is_final`] says no, with the same arguments.
///
/// A new number needs the final refusal of a server that every send went to
/// ([`Sends::all_went_to`]). Each further server that a send goes to can keep a late copy, and then
/// no refusal ends the number. So the client goes back wherever that server will do the write, or
/// will say for good that it does not:
///
/// - Its range is frozen for a merge. The freeze ends, or another range takes this one in.
/// - Its range holds the key, and is not older than the client's descriptor. It refused the entry as
///   one from before a merge, since it had not applied the merge when it proposed the entry
///   ([`entry`]). It has by now.
///
/// A replica that lags has an older descriptor, and can lag for as long as it is cut off. From
/// there the client goes on to the next voter.
// D-267
#[must_use]
pub fn goes_back(refusal: &[RangeDescriptor], range: RangeId, generation: u64, key: &[u8]) -> bool {
    refusal.iter().any(|own| {
        own.range == range
            && (own.state.is_subsumed() || (own.generation >= generation && own.contains(key)))
    })
}

/// Whether a write that names its range at `generation` is from before the last merge that gave the
/// range keys. A replica refuses it then, whatever its key: when it receives it, and again when its
/// entry applies, since a leader can propose it before it has applied the merge.
///
/// It is what a copy needs that comes late. A split took the key away, and the client wrote again in
/// the right half, under a new number. The merge brings the key back, and with it a range that holds
/// the key and has no record of the copy.
///
/// The refusal is final ([`is_final`]): `since` never falls, so the replica refuses every copy.
// D-267
#[must_use]
pub const fn is_from_before(own: &RangeDescriptor, generation: u64) -> bool {
    generation < own.since
}

/// Whether a replica whose descriptor is `own` refuses `command`, named at `generation`, as a write
/// from before the last merge that gave the range keys. Both looks ask this: the one at the receipt
/// with what the request names, and the one at the apply with what the entry says ([`entry`]).
///
/// Only a write is asked. An operator's command names no generation, and whoever sends one asks
/// again under the same number, so a late copy of it is no second effect under another one.
// D-267
#[must_use]
pub fn is_fenced(own: &RangeDescriptor, command: &Command, generation: u64) -> bool {
    is_write(command) && is_from_before(own, generation)
}

/// The bytes of the entry that a leader proposes for `command`, whose client named the range at
/// `generation`. `since` is the one of the leader's own descriptor.
///
/// Every replica asks the entry of a write whether it is from before the last merge, so the entry
/// has to say what its client went by. It does so only in a range that has taken another in: the
/// log of a range that never merged has the bytes that it always had.
///
/// A leader that has not applied the merge yet leaves the generation out, and the entry counts as
/// named at 0. So it is refused behind the merge, also where its client knew of the merge. No late
/// copy gets in by that. The refusal is not final for such a client ([`is_final`]), which goes
/// again under the same number.
// D-267
#[must_use]
pub fn entry(command: &Command, generation: u64, since: u64) -> Bytes {
    if since == 0 || generation == 0 || !is_write(command) {
        return command.encode();
    }
    let write = Box::new(command.clone());
    Command::WriteAt { generation, write }.encode()
}

/// The servers that a request has been sent to under its current number.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct Sends {
    number: u64,
    to: Vec<u64>,
    /// How many sends the number had, those to the same server too.
    times: u64,
}

impl Sends {
    /// Notes a send to `server` under `number`. A new number starts the list again.
    pub fn sent(&mut self, number: u64, server: u64) {
        if self.number != number {
            self.number = number;
            self.to.clear();
            self.times = 0;
        }
        self.times += 1;
        if !self.to.contains(&server) {
            self.to.push(server);
        }
    }

    /// Whether every send of the current number went to `server`.
    ///
    /// It is asked when `server` has refused the write because its range no longer has the key. That
    /// closes every send that went there: the server has no record of having proposed the write
    /// ([`may_stand`]), and what it proposes from now on stands after the split and applies as
    /// nothing. It closes no send that went elsewhere. A server that answered "not the leader" can
    /// have come to lead before the split, and have proposed a late copy of its send then.
    #[must_use]
    pub fn all_went_to(&self, server: u64) -> bool {
        self.to.iter().all(|to| *to == server)
    }

    /// Whether the current number was sent once, and to `server`.
    ///
    /// It is asked when the node at `server` says of itself that it has no place in this cluster
    /// ([`NoMemberYet`], [`AnotherCluster`]). It took no copy that it refused so, and the network
    /// brings a send once at most (D-015), so a single send has not happened. Two are another
    /// matter, also where both went there: the node can have been a member when the first one came,
    /// and have another disk since.
    ///
    /// [`NoMemberYet`]: ananke_raft::apply::SplitRefusal::NoMemberYet
    /// [`AnotherCluster`]: ananke_raft::apply::SplitRefusal::AnotherCluster
    // D-310
    #[must_use]
    pub fn went_once_to(&self, server: u64) -> bool {
        self.times == 1 && self.to == [server]
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ananke_raft::apply::Outcome;
    use bytes::Bytes;

    /// A refusal ends a number only where the range that was asked can never do the write again.
    // D-259
    #[test]
    fn a_refusal_is_final_only_where_the_range_has_left_the_key_behind() {
        use ananke_env::RangeState::{Live, Subsumed};
        const ASKED: RangeId = RangeId(3);
        let held =
            |range, (start, end): (&'static str, &'static str), generation| RangeDescriptor {
                range,
                start: Bytes::from_static(start.as_bytes()),
                end: Bytes::from_static(end.as_bytes()),
                generation,
                voters: Vec::new(),
                state: Live,
                since: 0,
            };
        let frozen = RangeDescriptor {
            state: Subsumed {
                into: 2,
                into_start: Bytes::from_static(b"a"),
                begun: 7,
                index: 9,
            },
            ..held(ASKED, ("k", "z"), 5)
        };
        // Range 3 took its right neighbour in, and the merge's own generation is `since`.
        let gained = |generation, since| RangeDescriptor {
            since,
            ..held(ASKED, ("a", "z"), generation)
        };
        let other = RangeId(2);
        // The request named range 3 at generation 5 for the key `m`. Where the refusal is not final:
        // whether the client goes back to the server that sent it.
        let goes_on_from = [
            "a replica that lags",
            "a merged range that lags",
            "nothing",
            "an owner from before",
        ];
        let cases: [(&str, bool, Vec<RangeDescriptor>); 15] = [
            ("frozen", false, vec![frozen.clone()]),
            (
                "split at the key's left",
                true,
                vec![held(ASKED, ("a", "k"), 6)],
            ),
            (
                "the span at the generation named",
                true,
                vec![held(ASKED, ("a", "k"), 5)],
            ),
            (
                "a replica that lags",
                false,
                vec![held(ASKED, ("a", "k"), 4)],
            ),
            ("nothing", false, vec![]),
            (
                "taken in, and no replica left",
                true,
                vec![held(other, ("a", "z"), 6)],
            ),
            (
                "taken in, and still frozen",
                true,
                vec![frozen.clone(), held(other, ("a", "z"), 6)],
            ),
            (
                "an owner from before",
                false,
                vec![held(other, ("a", "z"), 5)],
            ),
            (
                "a neighbour",
                false,
                vec![frozen.clone(), held(other, ("a", "k"), 6)],
            ),
            // The range has the key again, and refuses what is from before.
            ("from before a merge", true, vec![gained(6, 6)]),
            (
                "and from before a later change too",
                true,
                vec![gained(8, 6)],
            ),
            (
                "from before a merge, and frozen for the next",
                true,
                vec![RangeDescriptor {
                    generation: 6,
                    since: 6,
                    ..frozen
                }],
            ),
            (
                "named at the merge's own generation",
                false,
                vec![gained(5, 5)],
            ),
            ("from after a merge", false, vec![gained(7, 4)]),
            ("a merged range that lags", false, vec![gained(4, 4)]),
        ];
        for (what, last, refusal) in cases {
            assert_eq!(is_final(&refusal, ASKED, 5, b"m"), last, "{what}");
            if !last {
                let back = goes_back(&refusal, ASKED, 5, b"m");
                assert_eq!(back, !goes_on_from.contains(&what), "{what}");
            }
        }
    }

    /// The fence has one edge, the merge's own generation, and a range that never merged has none.
    // D-267
    #[test]
    fn a_write_is_from_before_a_merge_only_below_its_generation() {
        let own = |generation, since| RangeDescriptor {
            range: RangeId(3),
            start: Bytes::from_static(b"a"),
            end: Bytes::from_static(b"z"),
            generation,
            voters: Vec::new(),
            state: ananke_env::RangeState::Live,
            since,
        };
        // The range's own later changes do not move the edge.
        for generation in [6, 9] {
            for (named, before) in [(0, true), (5, true), (6, false), (9, false)] {
                assert_eq!(
                    is_from_before(&own(generation, 6), named),
                    before,
                    "{named}"
                );
            }
        }
        for named in [0, 1, u64::MAX] {
            assert!(!is_from_before(&own(9, 0), named), "{named}");
        }
    }

    /// The entry of a write says what its client went by where the leader has applied a merge, and
    /// has the bytes of before everywhere else. An operator's command is not asked.
    // D-267
    #[test]
    fn a_leader_names_the_generation_only_where_the_range_has_taken_another_in() {
        let key = Bytes::from_static(b"m");
        let put = Command::Put {
            key: key.clone(),
            value: key.clone(),
        };
        let split = Command::Split {
            key: key.clone(),
            right: 9,
        };
        let own = RangeDescriptor {
            range: RangeId(3),
            start: Bytes::from_static(b"a"),
            end: Bytes::from_static(b"z"),
            generation: 6,
            voters: Vec::new(),
            state: ananke_env::RangeState::Live,
            since: 6,
        };
        let read = |bytes| Command::decode(bytes).expect("the log's bytes decode");
        // No merge, or none that the leader has applied: as it always was, whatever the client named.
        for generation in [0, 5, 6] {
            assert_eq!(entry(&put, generation, 0), put.encode());
        }
        for (generation, fenced) in [(5, true), (6, false), (7, false)] {
            let entry = read(entry(&put, generation, own.since));
            assert_eq!((entry.generation(), entry.bare()), (generation, &put));
            assert_eq!(is_fenced(&own, entry.bare(), entry.generation()), fenced);
        }
        // Without a generation the entry is from before every merge.
        assert!(is_fenced(&own, &put, read(put.encode()).generation()));
        for other in [split, Command::Get { key }] {
            assert_eq!(entry(&other, 7, own.since), other.encode());
            assert!(!is_fenced(&own, &other, 0), "{other:?}");
        }
    }

    #[test]
    fn a_record_stands_unless_the_log_shows_that_its_entry_was_replaced() {
        let record = (5, 2);
        // The entry itself is in the log, or its index is the snapshot's last.
        assert!(may_stand(record, Some(2), 1));
        assert!(may_stand(record, Some(2), 6));
        // Another leader's entry is there, of a later term or an earlier one.
        assert!(!may_stand(record, Some(3), 1));
        assert!(!may_stand(record, Some(1), 1));
        // Below the log nobody can say, and past its end the entry was cut off.
        assert!(may_stand(record, None, 7));
        assert!(!may_stand(record, None, 3));
    }

    #[test]
    fn an_entry_is_gone_only_where_the_log_is_committed() {
        let record = (5, 2);
        // Another entry is there, or the log ends before it, and the replica has not committed so far.
        assert!(!is_gone(record, Some(3), 1, 4));
        assert!(!is_gone(record, None, 1, 4));
        assert!(is_gone(record, Some(3), 1, 5));
        // The entry itself, committed or not, and one below a log that starts later.
        assert!(!is_gone(record, Some(2), 1, 4));
        assert!(!is_gone(record, Some(2), 1, 9));
        assert!(!is_gone(record, None, 7, 9));
    }

    #[test]
    fn a_write_that_is_proposed_again_keeps_the_places_that_can_still_commit() {
        let has = |places: &Places, place| places.any(|own| own == place);
        let mut places = Places::of((2, 1));
        // Committed up to 1, so what was at 2 can come back.
        places.again((4, 3), 1);
        assert_eq!(places.last(), (4, 3));
        assert!(has(&places, (2, 1)) && has(&places, (4, 3)));
        // Committed up to 2 now: whatever is there is settled.
        places.again((6, 5), 2);
        assert_eq!(places.last(), (6, 5));
        assert!(!has(&places, (2, 1)) && has(&places, (4, 3)));

        // The older one is left where the last is gone, and nothing where both are.
        let mut one = places.clone();
        assert!(one.forget(|place| place == (6, 5)));
        assert_eq!(one, Places::of((4, 3)));
        assert!(places.clone().forget(|place| place == (4, 3)));
        assert!(!places.forget(|_| true));
    }

    /// Of all commands these three write a client's key. A copy of one that is refused can write
    /// twice, whichever it is.
    #[test]
    fn a_put_a_delete_and_a_swap_are_writes_and_no_other_command_is() {
        let key = Bytes::from_static(b"k");
        let put = Command::Put {
            key: key.clone(),
            value: key.clone(),
        };
        let delete = Command::Delete { key: key.clone() };
        let swap = Command::Cas {
            key: key.clone(),
            expect: None,
            value: key.clone(),
        };
        for write in [put, delete, swap] {
            assert!(is_write(&write), "{write:?}");
        }
        let split = Command::Split {
            key: key.clone(),
            right: 7,
        };
        for other in [Command::Get { key }, Command::DescribeRange, split] {
            assert!(!is_write(&other), "{other:?}");
        }
    }

    #[test]
    fn a_refusal_counts_only_from_the_last_target_and_for_its_range() {
        let refusals = [
            Reply::NotLeader { leader: None },
            Reply::RangeMismatch {
                descriptors: Vec::new(),
            },
        ];
        for refusal in &refusals {
            assert!(counts(refusal, true, true));
            assert!(!counts(refusal, false, true));
            assert!(!counts(refusal, true, false));
        }
        assert!(counts(&Reply::Outcome(Outcome::Done), false, false));
    }

    #[test]
    fn a_new_number_starts_the_list_of_servers_again() {
        let mut sends = Sends::default();
        assert!(sends.all_went_to(3));
        sends.sent(7, 3);
        sends.sent(7, 3);
        assert!(sends.all_went_to(3));
        assert!(!sends.all_went_to(1));
        sends.sent(7, 1);
        assert!(!sends.all_went_to(3));
        assert!(!sends.all_went_to(1));
        sends.sent(8, 1);
        assert!(sends.all_went_to(1));
    }

    #[test]
    fn a_second_send_to_the_same_server_is_not_one_send() {
        let mut sends = Sends::default();
        assert!(!sends.went_once_to(3));
        sends.sent(7, 3);
        assert!(sends.went_once_to(3));
        assert!(!sends.went_once_to(1));
        sends.sent(7, 3);
        assert!(!sends.went_once_to(3));
        sends.sent(8, 3);
        assert!(sends.went_once_to(3));
        sends.sent(8, 1);
        assert!(!sends.went_once_to(3) && !sends.went_once_to(1));
    }
}
