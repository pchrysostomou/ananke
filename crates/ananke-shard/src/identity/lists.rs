//! The list that each node has: how many stores each number has had, and the last of them, of the three that
//! founded the cluster and of every node beyond them. What a node takes from another one's list is decided here,
//! without a socket or a disk, for [`mod@super::named`] and for the model of a `replace` alike.
// D-314, D-319, D-327

use std::collections::BTreeMap;

use super::head::{Head, Here, Listed};
use super::{NodeFile, Variant};

/// How many stores a number has had, and the last of them.
pub type Place = (u64, u64);

/// The store of a node that is gone for good. No node draws it, and no packet comes from it.
// D-330
pub const GONE: u64 = u64::MAX;

/// The nodes as a list has them.
pub type Places = BTreeMap<u64, Place>;

/// The list of `node`.
#[must_use]
pub fn places(node: &NodeFile) -> Places {
    let peers = node.peers.iter();
    peers
        .map(|(id, peer)| (*id, (peer.count, peer.store)))
        .collect()
}

/// Those of `listed` that have a store.
fn with_a_store<'a>(listed: impl Iterator<Item = &'a Listed>) -> Places {
    let listed = listed.filter(|one| one.count > 0 && one.store != 0);
    listed
        .map(|one| (one.node, (u64::from(one.count), one.store)))
        .collect()
}

/// The three in an answer, less those that have no store on its list.
#[must_use]
pub fn told(here: &Here) -> Places {
    with_a_store(here.list.iter())
}

/// The nodes beyond the three in an answer, as [`told`] has the three.
// D-327
#[must_use]
pub fn beyond(here: &Here) -> Places {
    with_a_store(here.beyond.iter().flatten().map(|one| &one.listed))
}

/// The two lists node by node, by the higher count. Under one count `one` stays.
#[must_use]
pub fn joined(one: &Places, other: &Places) -> Places {
    let mut all = one.clone();
    for (id, place) in other {
        let known = all.entry(*id).or_insert(*place);
        if place.0 > known.0 {
            *known = *place;
        }
    }
    all
}

/// Whether the store that sent `head` has its node's place on `list`.
#[must_use]
pub fn stands(list: &Places, head: &Head) -> bool {
    list.get(&head.node).map(|(_, store)| *store) == Some(head.store)
}

/// What the list of another member brings a node.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Brings {
    /// The stores of others that it does not have on file, each under a higher count.
    pub newer: Places,
    /// How many stores its own number has had, where another disk has its place. The node ends.
    // D-318
    pub ends: Option<u64>,
    /// Each second store that the list tells of, for the log: of which node, what was told, and what is on file.
    pub two: Vec<(u64, Place, Place)>,
}

/// Whether `list` has a later store than `mine` somewhere, and no line of `mine` goes back with it.
fn newer(list: &Places, mine: &Places) -> bool {
    let keeps = |(id, mine): (&u64, &Place)| {
        list.get(id)
            .is_some_and(|place| place.0 > mine.0 || place == mine)
    };
    list != mine && mine.iter().all(keeps)
}

/// The newer lists of the three that a node beyond them has heard of and does not go by yet: of each of the three the
/// last one that it gave in an answer, with the store that gave it. In memory alone.
// D-327
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Given(BTreeMap<u64, (u64, Places)>);

impl Given {
    /// Whether one of the three has a newer list. Then the node asks each of them for its own, until two agree.
    #[must_use]
    pub fn waits(&self) -> bool {
        !self.0.is_empty()
    }

    /// The store of `head` has given `list`, and the node goes by `mine`. Gives the newer list that two of the three have
    /// given alike, where each of the two has its own place on it.
    fn alike(&mut self, mine: &Places, head: &Head, list: Places) -> Option<Places> {
        self.0.insert(head.node, (head.store, list));
        self.0.retain(|id, (store, list)| {
            list.get(id).map(|(_, on)| on) == Some(store) && newer(list, mine)
        });
        let two = self.0.iter().find_map(|(id, (_, list))| {
            let mut others = self.0.iter().filter(|(other, _)| *other > id);
            others
                .any(|(_, (_, other))| other == list)
                .then(|| list.clone())
        })?;
        self.0.retain(|_, (_, list)| newer(list, &two));
        Some(two)
    }
}

/// What the answer `here` of a member, behind `head`, brings node `own`, which has the list `file` on its disk
/// and has heard of `waiting`, which is not written yet. `three` founded the cluster.
///
/// *Only the three speak for the three.* An answer of a node beyond them has its lines beyond, and nothing else counts.
/// With a line of its own it stands on every joined list, so by its word one of the three would take what it has refused.
///
/// *And a node beyond takes the list of the three as two of them give it alike* ([`Given`]). Then each store on it is on
/// the disks of both others of its number, and the one before it is heard by neither. By the word of one alone the node
/// could have a store that the others refuse for good. They would go by other counts than it does, and nobody would hear it.
// D-327
#[must_use]
pub fn brings(
    own: u64,
    three: [u64; 3],
    (file, waiting): (&Places, &Places),
    given: &mut Given,
    (head, here): (&Head, &Here),
    rules: Variant,
) -> Brings {
    let one_of_them = three.contains(&head.node);
    let mut theirs = beyond(here);
    if one_of_them || rules == Variant::BeyondSpeaksForTheThree {
        theirs.extend(told(here));
    }
    let mut brings = by(own, file, waiting, head, &theirs, rules);
    let by_one = matches!(
        rules,
        Variant::BeyondSpeaksForTheThree | Variant::BeyondGoesByOne
    );
    if !three.contains(&own) && !by_one {
        brings.newer.retain(|id, _| !three.contains(id));
        if one_of_them {
            let mut mine = joined(file, waiting);
            mine.retain(|id, _| three.contains(id));
            let two = given.alike(&mine, head, told(here)).unwrap_or_default();
            let later = two
                .into_iter()
                .filter(|(id, place)| mine.get(id) != Some(place));
            brings.newer.extend(later);
        }
    }
    brings
}

/// What the lines `theirs` bring, which the member of `head` has given.
///
/// Of each node the higher count counts, and a node beyond the three that is not on file yet is taken as it is told.
/// Nobody is a member before its store is the one of its number, so its own word is enough for that (D-327). That holds
/// once `add` writes a record by comparison. Until then two machines can both say that they are node 4, and each can be
/// heard by another node. A list that has another store for `own` brings nothing: where the
/// store on file for its sender says so, this node has been replaced (D-318). Two stores under one count are
/// never made, so nothing changes there.
///
/// *And who gives a list has to stand on the joined one.* The old store of node 2 has the new store of node 3 on
/// its list, and goes on answering. Node 1 has refused that store, since by its own list node 2 has another
/// disk by now, which has nothing yet. By the old one's list it would take it all the same, and the last store
/// that has everything would be out.
// D-314, D-318, D-319
fn by(
    own: u64,
    file: &Places,
    waiting: &Places,
    head: &Head,
    theirs: &Places,
    rules: Variant,
) -> Brings {
    let mut brings = Brings::default();
    for (id, told) in theirs {
        let Some(keeps) = file.get(id) else {
            if *id != own {
                brings.newer.insert(*id, *told);
            }
            continue;
        };
        let replaced = *id == own && told.0 > keeps.0;
        if replaced || told.0 == keeps.0 && told.1 != keeps.1 {
            brings.two.push((*id, *told, *keeps));
        }
        if replaced {
            // D-318: a stranger's word is not enough, and no equal count is.
            let on_file = match rules {
                Variant::ListUsedBeforeWritten => stands(&joined(file, waiting), head),
                _ => stands(file, head),
            };
            let ends = on_file && told.1 != keeps.1 && rules != Variant::OldStoreStays;
            brings.ends = ends.then_some(told.0);
            brings.newer.clear();
            return brings;
        }
        let lower = rules == Variant::LowerCountWins && told.0 < keeps.0;
        if *id != own && (told.0 > keeps.0 || lower) {
            brings.newer.insert(*id, *told);
        }
    }
    let all = joined(&joined(file, waiting), theirs);
    if !stands(&all, head) && rules != Variant::ListFromAnyStore {
        brings.newer.clear();
    }
    brings
}
