//! The list that each node has: how many stores each number has had, and the last of them, of the three that
//! founded the cluster and of every node beyond them. What a node takes from another one's list is decided here,
//! without a socket or a disk, for [`mod@super::named`] and for the model of a `replace` alike.
// D-314, D-319, D-327

use std::collections::BTreeMap;

use super::head::{Head, Here, Listed};
use super::{NodeFile, Variant};

/// How many stores a number has had, and the last of them.
pub type Place = (u64, u64);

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

/// What the answer `here` of a member, behind `head`, brings node `own`, which has the list `file` on its disk
/// and has heard of `waiting`, which is not written yet.
///
/// Of each node the higher count counts, and a node beyond the three that is not on file yet is taken as it is told.
/// Nobody is a member before its store is the one of its number, so its own word is enough for that (D-327). A list
/// that has another store for `own` brings nothing: where the
/// store on file for its sender says so, this node has been replaced (D-318). Two stores under one count are
/// never made, so nothing changes there.
///
/// *And who gives a list has to stand on the joined one.* The old store of node 2 has the new store of node 3 on
/// its list, and goes on answering. Node 1 has refused that store, since by its own list node 2 has another
/// disk by now, which has nothing yet. By the old one's list it would take it all the same, and the last store
/// that has everything would be out.
// D-314, D-318, D-319
#[must_use]
pub fn brings(
    own: u64,
    file: &Places,
    waiting: &Places,
    head: &Head,
    here: &Here,
    rules: Variant,
) -> Brings {
    let mut theirs = beyond(here);
    theirs.extend(told(here));
    let mut brings = Brings::default();
    for (id, told) in &theirs {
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
    let all = joined(&joined(file, waiting), &theirs);
    if !stands(&all, head) && rules != Variant::ListFromAnyStore {
        brings.newer.clear();
    }
    brings
}
