//! How a new store takes the place of a lost one (`replace`): what the node does that gets it
//! ([`Replacing`]), and what a node of the cluster says to it ([`asked`]). Nothing here touches a disk or a
//! socket: whoever drives it does the actions of a step in their order, as with [`mod@super::step`].
//!
//! Here node 3 has lost its disk, Y is the store that was on it, Z is the new one, and 1 and 2 are the
//! others. Each write is one step, and what it says counts once it has ended.
//!
//! | | Who | What | On whose disk |
//! |---|---|---|---|
//! | S1 | 3 | asks 1 and 2. Both have to be members of one cluster with its `[cluster]`, each has to speak for the store that stands on their joined list, both have to be settled, and for ten seconds neither may have heard Y | |
//! | S2 | 3 | draws Z, takes a count that no other store has had, and writes the joined list with it | 3: `joining replace` |
//! | S3 | 3 | asks both on. As long as both say that they are settled, and that nobody has heard Y for ten seconds, it says `Take` to whoever does not have Z yet. The counts in the head are those of S2 | |
//! | S4 | 1, 2 | compare the counts, write Z into their lists, and only then say `Here` | 1 and 2: Z |
//! | S5 | 3 | has heard from both, by this very list, that they have Z: its engine gets the mark of a loss | 3: an empty engine, lost |
//! | S6 | 3 | has its place, and its server fills it as after any loss | 3: `member` |
//!
//! *One store for each count.* 1 and 2 write each count of a number once. So of two machines that both
//! run as node 3 at most one hears from both that they have its store under one count.
//!
//! *Both are asked before the first write.* Once 1 has Z on its list, 2 takes that list from it, whatever 2
//! would have said to Z itself.
//!
//! *A node that is not settled takes no new store, and one that has it already says so all the same.* Once both
//! have Z the old store is out, and a no would bring nothing back. It would only keep Z from being filled at all.
//! But a node can lose what it has between S2 and S4 and keep its list. So no `Take` goes out by what a node has
//! said before the last one.
//!
//! *The ten seconds hold for each `Take`, and behind a start they begin anew.* Whoever has Z tells Y so, and Y
//! ends (D-318). Where Y does not reach that node, the other one says that it hears Y, and the order waits. And a
//! member that was cut off may not know of a range that the two others have split off. That split needs Y, so it
//! lies before the ten seconds, and the question to that member lies behind them.
//!
//! *Why the counts of the two others are compared* (S4). Node 1 is away. Node 2 takes Z, and then its disk
//! is lost. Y was not lost, and comes back. Node 2 gets a new store, by 1 and Y, and is not settled yet. Now a
//! late `Take` of Z comes to 1. Taken there, it would leave 1 alone beside two stores that have nothing, and
//! would put out Y, which has everything. But it says how many stores node 2 has had when it was decided on.
//!
//! No program runs this yet: a start that finds `joining replace` ends (D-318).
// D-319

use std::collections::BTreeMap;

use super::founding::{Packet, To};
use super::head::{Head, Here, Is, No, Refused, Take};
use super::lists::{Places, joined, places, stands, told};
use super::step::{Action, Configured, End, EngineSays, Own};
use super::{NodeFile, Order, Peer, Run, Standing, Variant};

/// For how many seconds nobody may have heard the old store before the first write.
const QUIET: u32 = 10;

/// What a node does with a [`Take`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Answer {
    /// It writes this into `NODE`, and says `Here` once it is on the disk.
    Writes(NodeFile),
    /// It has this store under this count, and says `Here`.
    Has,
    /// It says `Refused`.
    Refuses(No),
}

/// S4: what the node whose `NODE` holds `node` does with `take`, which came from `at` behind `head`. So many of
/// its replicas are `unsettled`, as in its [`Here`].
///
/// Whoever writes `NODE` asks this directly before that write: a newer list can have come since the packet.
#[must_use]
pub fn asked(
    node: &NodeFile,
    unsettled: Option<u32>,
    at: &str,
    head: &Head,
    take: &Take,
    rules: Variant,
) -> Answer {
    let ours = node.standing == Standing::Member && node.cluster == head.cluster;
    if !ours || node.node == head.node {
        return Answer::Refuses(No::NoMember);
    }
    let mine = places(node);
    let counts: BTreeMap<u64, u64> = mine
        .keys()
        .copied()
        .zip(head.counts.map(u64::from))
        .collect();
    let (Some(&(count, store)), Some(&new)) = (mine.get(&head.node), counts.get(&head.node)) else {
        return Answer::Refuses(No::AnotherList);
    };
    let has = (new, head.store) == (count, store);
    let higher = new > count || (rules == Variant::OneCountTwice && new == count);
    if !has && !higher {
        return Answer::Refuses(No::AnotherStore);
    }
    let same = |(id, (count, _)): (&u64, &(u64, u64))| {
        *id == head.node || counts.get(id) == Some(count) || rules == Variant::TakeWithoutCompare
    };
    if !has && !mine.iter().all(same) {
        return Answer::Refuses(No::AnotherList);
    }
    if has && rules != Variant::UnsettledSaysNo {
        return Answer::Has;
    }
    // Beside a second store that is not settled the new one could not be filled.
    if unsettled != Some(0) && !take.gone && rules != Variant::UnsettledTakes {
        return Answer::Refuses(No::Unsettled(unsettled));
    }
    if has {
        return Answer::Has;
    }
    let mut next = node.clone();
    let new = Peer {
        count: new,
        store: head.store,
        // Nothing that was known of the old one holds for the new one, and it is where it speaks from.
        run: Run::default(),
        at: at.to_owned(),
    };
    next.peers.insert(head.node, new);
    Answer::Writes(next)
}

/// For what an order waits, or why it ends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Waits {
    /// This node is none of the three that have founded the cluster. The order ends.
    Beyond,
    /// The `[cluster]` of this node is another one. The order ends.
    AnotherCluster(u64),
    /// Neither of the others belongs to a cluster. The order ends.
    NoCluster,
    /// The two others are members of two clusters. The order ends.
    TwoClusters,
    /// This node has not answered.
    Answer(u64),
    /// This node is no member: it founds a cluster, or takes a place itself.
    NoMember(u64),
    /// Who answers as this node is a store whose place another one has.
    OldStore(u64),
    /// So many replicas of this node are not settled. `None` is a node that does not know, or whose version
    /// cannot say it.
    Unsettled(u64, Option<u32>),
    /// This node has heard the old store less than ten seconds ago.
    OldRuns(u64),
    /// Nobody has heard the old store, and the ten seconds are not over.
    Quiet,
    /// This node has yet another new store on its list: a second machine wants the same place.
    AnotherStore(u64),
    /// This node goes by an older list, and gets the newer one from the third.
    Behind(u64),
}

impl Waits {
    /// Whether waiting is of no use.
    #[must_use]
    pub fn ends(self) -> bool {
        matches!(
            self,
            Waits::Beyond | Waits::AnotherCluster(_) | Waits::NoCluster | Waits::TwoClusters
        )
    }
}

/// What a node has heard: the head of an answer, and the answer.
type Heard = (Head, Here);

fn is_member(heard: &&Heard) -> bool {
    heard.1.is == Is::Stands(Standing::Member)
}

/// What the answers of both others come to.
struct Both {
    /// Their lists, joined.
    list: Places,
    cluster: u64,
    /// Who of them does not have the store of this node under its count.
    lack: Vec<u64>,
}

/// The node that gets the place, from the order to where its server runs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Replacing {
    is: Configured,
    random: u32,
    rules: Variant,
    /// What `NODE` holds, once something is written.
    node: Option<NodeFile>,
    /// What it holds when the last step is done.
    next: Option<NodeFile>,
    /// A person's word that the lost disk cannot be read any more.
    gone: bool,
    /// Whether `NODE` has the newest list that it knows of, so that it may say `Take` (S3). Else this is S1.
    takes: bool,
    /// The question that is open. It ends with the next write, with a newer list, with the ten seconds, and with
    /// each `Take`.
    question: Option<u64>,
    /// The answers to it that count for something, by the nodes and the stores that gave them. All blank disks
    /// have the store 0.
    heard: BTreeMap<(u64, u64), Heard>,
    /// Who has said no to it, and why.
    refused: BTreeMap<u64, No>,
    /// For how many seconds nobody has heard the old store since the first question.
    quiet: Option<u32>,
    /// Whether the open question was asked after the ten seconds. Only its answers count for S2 and for a `Take`.
    last: bool,
    /// Who has heard the old store in that time, and who has a second new one.
    old_runs: Option<u64>,
    another: Option<u64>,
}

impl Replacing {
    /// A node on a blank disk with an order. `random` is the number that this start has drawn, and `gone` is the
    /// person's word that the lost disk cannot be read any more.
    #[must_use]
    pub fn new(is: Configured, random: u32, gone: bool, rules: Variant) -> Self {
        Self {
            is,
            random,
            rules,
            node: None,
            next: None,
            gone,
            takes: false,
            question: None,
            heard: BTreeMap::new(),
            refused: BTreeMap::new(),
            quiet: None,
            last: false,
            old_runs: None,
            another: None,
        }
    }

    /// A start that finds `joining replace`, and `engine` under the engine's name. It goes on at S3 with the
    /// same store, also behind S4 and S5. The person's word is not on the disk, so whoever has given it gives
    /// it again.
    ///
    /// # Errors
    ///
    /// Why the start ends: `NODE` is another node's or of another `[cluster]`, or the engine is not its own.
    pub fn goes_on(
        is: Configured,
        node: NodeFile,
        engine: &EngineSays,
        random: u32,
        rules: Variant,
    ) -> Result<(Self, Vec<Action>), End> {
        if node.node != is.node {
            return Err(End::AnotherNode(node.node));
        }
        if node.founding != is.founding {
            return Err(End::AnotherFounding);
        }
        // Nobody has ever made a whole engine for this store.
        if !matches!(engine.own(node.store, rules), Own::None | Own::Cut) {
            return Err(End::AnotherEngine);
        }
        let node = node.started(random);
        let mut goes = Self::new(is, random, false, rules);
        goes.next = Some(node.clone());
        Ok((goes, vec![Action::Write(node)]))
    }

    /// What `NODE` holds as far as this process knows.
    #[must_use]
    pub fn node(&self) -> Option<&NodeFile> {
        self.node.as_ref()
    }

    /// The order comes again. No other store is drawn for it, and the person's word holds from then on.
    pub fn again(&mut self, gone: bool) {
        self.gone |= gone;
    }

    /// Whether nothing is to be done any more, or not before the last step is.
    fn rests(&self) -> bool {
        let member = |node: &NodeFile| node.standing == Standing::Member;
        self.next.is_some() || self.node.as_ref().is_some_and(member)
    }

    fn others(&self) -> Vec<u64> {
        let three = self.is.three.into_iter();
        three.filter(|node| *node != self.is.node).collect()
    }

    /// A second has gone by. `fresh` is a new random number, never 0.
    pub fn second(&mut self, fresh: u64) -> Vec<Action> {
        if self.rests() {
            return Vec::new();
        }
        self.quiet = Some(self.quiet.map_or(0, |quiet| quiet.saturating_add(1)));
        if self.quiet >= Some(QUIET) && !self.last {
            (self.question, self.last) = (None, true);
            self.heard.clear();
        }
        let question = *self.question.get_or_insert(fresh);
        let cluster = self.node.as_ref().map_or(0, |node| node.cluster);
        let says = if self.takes && self.rules == Variant::TakesUnasked {
            let gone = self.gone;
            Packet::Take(Take { question, gone })
        } else {
            Packet::Ask(question, cluster)
        };
        let to = |node| Action::Send(To::Node(node), says.clone());
        self.others().into_iter().map(to).collect()
    }

    /// An answer to a question. `fresh` is a new random number, never 0: Z gets it if this is S2, and the next
    /// question if this is S3.
    pub fn hears(&mut self, head: &Head, here: &Here, fresh: u64) -> Vec<Action> {
        let open = !self.rests() && self.question == Some(here.question);
        if !open || !self.others().contains(&head.node) {
            return Vec::new();
        }
        if self.takes && self.is_behind(head, here) {
            self.back(None);
            return Vec::new();
        }
        let mine = self.node.as_ref().map_or(0, |node| node.store);
        let old = here.list.iter().find(|one| one.node == self.is.node);
        let ago = old.filter(|one| one.store != 0 && one.store != mine);
        if let (Some(ago), Some(quiet)) = (ago.and_then(|one| one.heard), self.quiet)
            && u64::from(ago) < u64::from(quiet) * 1000
        {
            (self.quiet, self.last) = (Some(ago / 1000), false);
            self.old_runs = Some(head.node);
        }
        self.refused.remove(&head.node);
        self.heard.insert((head.node, head.store), (*head, *here));
        match self.fits() {
            Ok(both) if self.takes => self.takes_on(&both, fresh),
            Ok(both) => self.draws(both.list, both.cluster, fresh),
            Err(_) => Vec::new(),
        }
    }

    /// Whether `here` has a store that `NODE` does not have, under a higher count or under the same one. Only the
    /// list of a member counts, and only of one that stands on the joined list ([`mod@super::lists`]).
    fn is_behind(&self, head: &Head, here: &Here) -> bool {
        let mine = self.node.as_ref().map(places).unwrap_or_default();
        let theirs = told(here);
        let member = here.is == Is::Stands(Standing::Member);
        if !member || !stands(&joined(&mine, &theirs), head) {
            return false;
        }
        theirs.iter().any(|(id, (count, store))| {
            let known = mine.get(id);
            known.is_none_or(|(have, of)| count > have || (count == have && store != of))
        })
    }

    /// S1 and S3: what the order goes on with, or what stands against it.
    fn fits(&self) -> Result<Both, Waits> {
        let others = self.others();
        let &[one, other] = others.as_slice() else {
            return Err(Waits::Beyond);
        };
        let of = |node: u64| {
            self.heard
                .values()
                .filter(move |(head, _)| head.node == node)
        };
        let mut all = self.heard.values();
        if let Some((head, _)) = all.find(|(_, here)| here.founding != self.is.founding) {
            return Err(Waits::AnotherCluster(head.node));
        }
        let mut both: Vec<(&Heard, &Heard)> = Vec::new();
        let silent = others.iter().find(|node| of(**node).next().is_none());
        if let Some(node) = silent {
            let one = self.heard.values().find(is_member);
            let Some(one) = one.filter(|_| self.rules == Variant::AsksOne) else {
                return Err(Waits::Answer(*node));
            };
            both.push((one, one));
        } else {
            if self.heard.values().all(|(_, here)| here.is == Is::Blank) {
                return Err(Waits::NoCluster);
            }
            let mut none = others
                .iter()
                .filter(|node| !of(**node).any(|it| is_member(&it)));
            if let Some(node) = none.next() {
                return Err(Waits::NoMember(*node));
            }
            for one in of(one).filter(is_member) {
                both.extend(of(other).filter(is_member).map(|other| (one, other)));
            }
        }
        // More than one store can answer as one node, so any two that fit are enough.
        let mut why = Waits::Answer(one);
        let mine = self.node.as_ref().map(places).unwrap_or_default();
        let place = mine.get(&self.is.node).copied();
        for (one, other) in both {
            let ours = self.node.as_ref().map_or(one.0.cluster, |it| it.cluster);
            if one.0.cluster != other.0.cluster || one.0.cluster != ours {
                why = Waits::TwoClusters;
                continue;
            }
            let list = joined(&joined(&told(&one.1), &told(&other.1)), &mine);
            // Who is not on the joined list has lost its place, and neither its list nor its word counts.
            let out = [one, other].into_iter().find(|it| !stands(&list, &it.0));
            if let Some((head, _)) = out.filter(|_| self.rules != Variant::OldStoreAnswers) {
                why = Waits::OldStore(head.node);
                continue;
            }
            let has = |(head, here): &&Heard, node| {
                head.node == node
                    && place.is_some()
                    && told(here).get(&self.is.node) == place.as_ref()
            };
            let lacks = |node: &u64| ![one, other].iter().any(|it| has(it, *node));
            let lack: Vec<u64> = others.iter().copied().filter(lacks).collect();
            // Once both have the store, the old one is out, and waiting brings nothing back.
            let landed = lack.is_empty() && self.rules != Variant::UnsettledSaysNo;
            let settled = |here: &Here| {
                here.unsettled == Some(0) || self.gone || self.rules == Variant::UnsettledTakes
            };
            let not = [one, other].into_iter().find(|it| !settled(&it.1));
            if let Some((head, here)) = not.filter(|_| !landed) {
                return Err(Waits::Unsettled(head.node, here.unsettled));
            }
            // Nobody asks for the old one any more once both have the new one.
            let any = lack.is_empty() || self.rules == Variant::TakesBesideTheOld;
            if !self.last && !(self.takes && any) {
                let another = self.another.map(Waits::AnotherStore);
                let waits = another.or(self.old_runs.map(Waits::OldRuns));
                return Err(waits.unwrap_or(Waits::Quiet));
            }
            let cluster = one.0.cluster;
            return Ok(Both {
                list,
                cluster,
                lack,
            });
        }
        Err(why)
    }

    /// S2.
    fn draws(&mut self, list: Places, cluster: u64, fresh: u64) -> Vec<Action> {
        let me = self.is.node;
        let first = Run {
            count: 1,
            random: self.random,
        };
        let before = self.node.as_ref();
        let (own, store, run) = before.map_or((0, fresh, first), |n| (n.count, n.store, n.run));
        // A count that somebody has for another store is passed over, whoever says it. Its own stays as long as
        // nobody has another store under it: some may have written it already.
        let given = self.heard.values().filter_map(|(_, here)| {
            let there = told(here).get(&me).copied();
            there.filter(|(_, other)| *other != store)
        });
        let given = given.map(|(count, _)| count).max().unwrap_or(0);
        let count = if own > given { own } else { given + 1 };
        let peer = |(count, store), run| Peer {
            count,
            store,
            run,
            at: "-".to_owned(),
        };
        let others = list.into_iter().filter(|(id, _)| *id != me);
        let mut peers: BTreeMap<u64, Peer> = others
            .map(|(id, place)| (id, peer(place, Run::default())))
            .collect();
        peers.insert(me, peer((count, store), run));
        let next = NodeFile {
            node: me,
            cluster,
            store,
            count,
            run,
            standing: Standing::Joining(Order::Replace),
            rebuilt: false,
            founding: self.is.founding,
            peers,
            gave_up: Vec::new(),
        };
        self.next = Some(next.clone());
        vec![Action::Write(next)]
    }

    /// S3, and behind it S5 and S6. Both have just said which list they have, by the one in `NODE`.
    fn takes_on(&mut self, both: &Both, fresh: u64) -> Vec<Action> {
        let Some(mut node) = self.node.clone() else {
            return Vec::new();
        };
        let one = self.rules == Variant::RunsAfterOneAnswer && both.lack.len() < 2;
        if !both.lack.is_empty() && !one {
            // The next one goes out by what both say after this one.
            self.question = Some(fresh);
            self.heard.clear();
            let (question, gone) = (fresh, self.gone);
            let to = |node| Action::Send(To::Node(node), Packet::Take(Take { question, gone }));
            return both.lack.iter().copied().map(to).collect();
        }
        let store = node.store;
        (node.standing, node.rebuilt) = (Standing::Member, true);
        let mut actions = vec![
            Action::MarkLost(store),
            Action::Write(node.clone()),
            Action::Run(Some(store)),
        ];
        if self.rules == Variant::MemberBeforeLost {
            actions.swap(0, 1);
        }
        self.next = Some(node);
        actions
    }

    /// One of the two others has said no to a [`Take`].
    pub fn refused(&mut self, head: &Head, no: &Refused) {
        let open = !self.rests() && self.takes && self.question == Some(no.question);
        let Some(node) = self.node.as_ref().filter(|_| open) else {
            return;
        };
        if !self.others().contains(&head.node) {
            return;
        }
        let mine = places(node).into_values().map(|(count, _)| count);
        let newer = mine
            .zip(head.counts)
            .any(|(have, there)| u64::from(there) > have);
        match no.why {
            No::AnotherStore => self.back(Some(head.node)),
            No::AnotherList if newer => self.back(None),
            why => {
                self.refused.insert(head.node, why);
            }
        }
    }

    /// Back to S1 with the store that it has: its list is not the newest one, or its count is given away.
    fn back(&mut self, another: Option<u64>) {
        (self.takes, self.last, self.question) = (false, false, None);
        (self.quiet, self.old_runs, self.another) = (None, None, another);
        self.heard.clear();
        self.refused.clear();
    }

    /// Every action of the last step has ended well.
    pub fn done(&mut self) {
        if let Some(node) = self.next.take() {
            // The ten seconds of S1 go on in S3.
            let (quiet, last) = (self.quiet, self.last);
            self.back(None);
            (self.takes, self.quiet, self.last) = (true, quiet, last);
            self.node = Some(node);
        }
    }

    /// For what the order waits now. `None` is a node that has its place, or that is about to write.
    #[must_use]
    pub fn waits(&self) -> Option<Waits> {
        if self.rests() {
            return None;
        }
        let why = self.fits().err()?;
        // Whoever has said no to a `Take` has not answered the next question yet.
        let Waits::Answer(node) = why else {
            return Some(why);
        };
        Some(match self.refused.get(&node) {
            None => why,
            Some(No::NoMember) => Waits::NoMember(node),
            Some(No::AnotherStore) => Waits::AnotherStore(node),
            Some(No::AnotherList) => Waits::Behind(node),
            Some(No::Unsettled(replicas)) => Waits::Unsettled(node, *replicas),
        })
    }
}

#[cfg(test)]
#[path = "replacing_model.rs"]
mod model;

#[cfg(test)]
#[path = "replacing_tests.rs"]
mod tests;
