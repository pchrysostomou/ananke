//! The driver of an order `replace` ([`mod@crate::identity::ordered`]) against the real books of the two others.
//! Node 3 has a blank disk. No packet goes by itself: a test gives each one and says when a member writes. So a
//! crash, a second copy and a packet that is late come exactly where the test wants them.
// D-323

use std::collections::VecDeque;
use std::time::Duration;

use ananke_raft::store::{Marker, joining_mark};

use super::*;
use crate::identity::file;
use crate::identity::founding::{Packet, To};
use crate::identity::head::Refused;
use crate::identity::ordered::Replaces;
use crate::identity::step::{
    Action, Configured, EngineDir, EngineSays, Event, Found, NodeSays, State,
};

const IS: Configured = Configured {
    node: 3,
    founding: 9,
    three: [1, 2, 3],
};

/// Node 3 runs on another machine now.
const HERE: u64 = 9;

/// For how many seconds a test waits for what node 3 is to do. It listens for ten before it writes anything.
const LONG: u64 = 60;

/// What node 3 does to its disk where nothing goes wrong, and that its server runs then.
const WAY: [&str; 4] = ["joining", "lost", "member", "runs"];

/// A packet on its way.
type Sent = (Head, Bytes);

/// Node 3 with the order, and nodes 1 and 2.
struct Three {
    state: State,
    /// The book of node 3's own socket: it makes the heads, and judges what comes.
    own: Book,
    members: BTreeMap<u64, Book>,
    /// How often each of them has written `NODE`.
    wrote: BTreeMap<u64, u32>,
    /// `NODE` of node 3, and the store whose engine has the mark of a loss.
    node: Option<NodeFile>,
    lost: Option<u64>,
    did: Vec<&'static str>,
    /// What node 3 has sent, and to whom. It comes where the test gives it, and is lost otherwise.
    way: VecDeque<(u64, Sent)>,
    /// The power goes directly behind this.
    dies: Option<&'static str>,
    dead: bool,
    seconds: u64,
    numbers: u64,
}

/// Who node 3 is with `node` in its file.
fn who(node: NodeFile) -> Identity {
    Identity {
        node,
        listen: place(HERE),
        ..is(Standing::Member, Variant::Correct)
    }
}

/// How a node names itself that has nothing on its disk.
fn blank() -> NodeFile {
    NodeFile {
        node: 3,
        cluster: 0,
        store: 0,
        count: 0,
        peers: BTreeMap::new(),
        gave_up: Vec::new(),
        ..is(Standing::Joining(Order::Init), Variant::Correct).node
    }
}

impl Three {
    /// Two settled nodes of the founding that go by `rules`, and the order at node 3.
    fn new(rules: Variant) -> Self {
        let members = [1, 2].map(|id| {
            let mut book = listing(id, rules, OLD_TWO, OLD_THREE);
            book.counts(Some((0, None)), Instant::ZERO);
            (id, book)
        });
        let mut it = Self {
            state: State::new(IS, 1, Variant::Correct),
            own: Book::new(who(blank()), 5),
            members: members.into(),
            wrote: BTreeMap::new(),
            node: None,
            lost: None,
            did: Vec::new(),
            way: VecDeque::new(),
            dies: None,
            dead: false,
            seconds: 0,
            numbers: 7000,
        };
        it.starts();
        it.step(Event::Replace(Replaces {
            node: 3,
            gone: false,
        }));
        it
    }

    fn now(&self) -> Instant {
        Instant::ZERO + Duration::from_secs(self.seconds)
    }

    fn fresh(&mut self) -> u64 {
        self.numbers += 1;
        self.numbers
    }

    /// The store that node 3 has drawn.
    fn store(&self) -> u64 {
        self.node.as_ref().expect("the first write").store
    }

    /// The process of node 3 begins, with what is on the disk. What was on its way is lost.
    fn starts(&mut self) {
        (self.dies, self.dead) = (None, false);
        self.way.clear();
        self.state = State::new(IS, 1, Variant::Correct);
        self.own = Book::new(who(self.node.clone().unwrap_or_else(blank)), 5);
        self.step(Event::Start);
    }

    fn finds(&self) -> Found {
        let read = |node: &NodeFile| NodeSays::Read(file::Read::Whole(node.clone()));
        let marked = |store: u64| {
            let mark = joining_mark(store);
            EngineSays {
                newest: Some((0, Marker::of(Some(&mark)))),
                first: Some(EngineDir {
                    marker: Some(mark),
                    bare: true,
                }),
                others: false,
            }
        };
        Found::There {
            node: self.node.as_ref().map_or(NodeSays::Missing, read),
            engine: self.lost.map(marked).unwrap_or_default(),
        }
    }

    /// Gives `event` to node 3 and does what comes of it, up to where its server runs or its power goes.
    fn step(&mut self, event: Event) {
        let mut event = Some(event);
        while let Some(next) = event.take() {
            for action in self.state.step(next) {
                let does = match action {
                    // D-324: what it tells to whoever has typed the order has tests of its own.
                    Action::Say(_) | Action::Tell(_) => continue,
                    Action::Look => {
                        event = Some(Event::Found(self.finds()));
                        continue;
                    }
                    Action::Send(To::Node(id), packet) => {
                        self.sends(id, packet);
                        continue;
                    }
                    Action::Write(node) => self.writes(node),
                    Action::MarkLost(store) => {
                        self.lost = Some(store);
                        "lost"
                    }
                    Action::Run(_) => {
                        self.did.push("runs");
                        return;
                    }
                    other => panic!("node 3 does {other:?}"),
                };
                self.did.push(does);
                event = Some(Event::Done);
                if self.dies == Some(does) {
                    self.dead = true;
                    return;
                }
            }
        }
    }

    fn writes(&mut self, node: NodeFile) -> &'static str {
        let member = node.standing == Standing::Member;
        for (id, book) in self.members.iter().filter(|_| member) {
            let has = book.is.node.peers[&3].store;
            let early = "node 3 is a member, and another one does not have it on its disk";
            assert_eq!(has, node.store, "{early}: node {id}");
        }
        self.own.becomes(who(node.clone()));
        self.node = Some(node);
        if member { "member" } else { "joining" }
    }

    /// As the wire of a node that waits does: a `Take` is for the store that the list has.
    fn sends(&mut self, id: u64, packet: Packet) {
        let (kind, to, body) = match packet {
            Packet::Ask(question, _) => (Kind::Ask, 0, ask(question)),
            Packet::Take(take) => {
                let store = self.own.is.node.peers[&id].store;
                (Kind::Take, store, take.encode())
            }
            other => panic!("node 3 sends {other:?}"),
        };
        self.way.push_back((id, (self.own.head(kind, to), body)));
    }

    /// The next second of node 3.
    fn asks(&mut self) {
        self.seconds += 1;
        let fresh = self.fresh();
        self.step(Event::Second(fresh));
    }

    /// A packet of node 3 comes to member `id`. Gives what it says at once.
    fn comes(&mut self, id: u64, (head, body): &Sent) -> Option<Kind> {
        let now = self.now();
        let book = self.members.get_mut(&id).expect("a member");
        let Verdict::Answer(kind, to, body) = book.judge(place(HERE), head, body, now) else {
            return None;
        };
        let says = (book.head(kind, to), body);
        self.hears(id, &says);
        Some(kind)
    }

    /// Member `id` writes what it has to, and says behind that what it has decided.
    fn keeps(&mut self, id: u64) {
        let now = self.now();
        let book = self.members.get_mut(&id).expect("a member");
        if let Some(next) = book.writes(now) {
            book.wrote(next);
            *self.wrote.entry(id).or_default() += 1;
        }
        if let Some((_, kind, to, body)) = book.decided(now) {
            let says = (book.head(kind, to), body);
            self.hears(id, &says);
        }
    }

    fn hears(&mut self, from: u64, (head, body): &Sent) {
        let now = self.now();
        let judged = self.own.judge(place(from), head, body, now);
        if self.dead || !matches!(judged, Verdict::Take(_)) {
            return;
        }
        let event = match head.kind {
            Kind::Here => {
                let here = Here::decode(body).expect("it reads");
                Event::Answer(*head, here, self.fresh())
            }
            Kind::Refused => Event::No(*head, Refused::decode(body).expect("it reads")),
            other => panic!("a member says {other:?}"),
        };
        self.step(event);
    }

    /// Seconds go by until the server of node 3 runs or its power goes. Each packet comes `times` times before the
    /// member writes, and as often less one behind the write.
    fn goes(&mut self, times: usize) {
        for _ in 0..LONG {
            self.asks();
            while let Some((id, sent)) = self.way.pop_front() {
                for at in 1..2 * times {
                    self.comes(id, &sent);
                    if at == times {
                        self.keeps(id);
                    }
                }
            }
            if self.dead || self.did.last() == Some(&"runs") {
                return;
            }
        }
        panic!("node 3 gets no place, and does {:?}", self.did);
    }

    /// Seconds go by until node 3 says `Take`. Gives those, and none of them has come yet.
    fn takes(&mut self) -> [(u64, Sent); 2] {
        for _ in 0..LONG {
            self.asks();
            for (id, sent) in std::mem::take(&mut self.way) {
                self.comes(id, &sent);
            }
            if !self.way.is_empty() {
                let takes: Vec<_> = self.way.drain(..).collect();
                return takes.try_into().expect("one for each of the others");
            }
        }
        panic!("node 3 never says `Take`");
    }

    /// Node 2 has lost its disk, and node 1 takes its new store in. That one has nothing yet.
    fn replaces_two(&mut self) {
        let head = Head {
            store: NEW_TWO.1,
            counts: [1, 2, 1],
            ..from(2, Kind::Take, 101)
        };
        let take = Take {
            question: 3,
            gone: false,
        };
        let now = self.now();
        let one = self.members.get_mut(&1).expect("a member");
        let says = one.judge(place(2), &head, &take.encode(), now);
        assert_eq!(says, Verdict::Done, "node 1 takes the new node 2");
        let rules = one.is.rules;
        self.keeps(1);
        let two = listing(2, rules, NEW_TWO, OLD_THREE);
        self.members.insert(2, two);
    }
}

// D-323
#[test]
fn a_blank_disk_gets_the_place_from_two_real_members() {
    let mut it = Three::new(Variant::Correct);
    it.goes(1);
    assert_eq!(it.did, WAY, "what node 3 does to its disk");
    let has = |book: &Book| {
        let peer = book.is.node.peers[&3].clone();
        (peer.count, peer.store, peer.at)
    };
    let place = (2, it.store(), place(HERE).to_string());
    let lists: Vec<_> = it.members.values().map(has).collect();
    assert_eq!(lists, [place.clone(), place], "node 3 on both lists");
}

/// Each packet of node 3 comes three times: twice before the member writes, and once behind that.
// D-323
#[test]
fn a_take_that_comes_again_gives_one_place() {
    let mut it = Three::new(Variant::Correct);
    it.goes(2);
    assert_eq!(it.did, WAY, "another copy changes what node 3 does");
    let once = BTreeMap::from([(1, 1), (2, 1)]);
    assert_eq!(it.wrote, once, "how often nodes 1 and 2 write one store");
}

/// The power of node 3 goes behind its first write, where node 1 alone has written the new store, and behind the
/// mark of a loss.
// D-323
#[test]
fn a_new_store_that_loses_its_power_between_its_two_writes_gets_the_place() {
    let first = |it: &mut Three| it.dies = Some("joining");
    let one_alone = |it: &mut Three| {
        let [(id, take), _] = it.takes();
        it.comes(id, &take);
        it.keeps(id);
        it.dead = true;
    };
    let mark = |it: &mut Three| it.dies = Some("lost");
    for crash in [first, one_alone, mark] {
        let mut it = Three::new(Variant::Correct);
        crash(&mut it);
        if !it.dead {
            it.goes(1);
        }
        let drawn = it.store();
        it.starts();
        it.goes(1);
        assert_eq!(it.store(), drawn, "behind a crash it is another store");
    }
}

/// Node 3 has said `Take` to both. Node 2 loses its disk, with whatever it has made of its own one, and gets a new
/// store by node 1 and the old node 3, whose disk was not lost after all. Only then the `Take` for node 1 comes.
/// Taken, it would leave node 1 alone beside two stores that have nothing.
// D-323
#[test]
fn a_take_from_before_the_other_member_was_replaced_is_refused() {
    let late = |rules| {
        let mut it = Three::new(rules);
        let [(_, take), _] = it.takes();
        it.replaces_two();
        // Node 3 goes on asking, and nobody hears it.
        for _ in 0..30 {
            it.asks();
        }
        it.way.clear();
        it.comes(1, &take);
        it.keeps(1);
        let has = two_and_three(&it.members[&1].is.node);
        (it, take, has)
    };
    let (it, _, has) = late(Variant::TakeWithoutCompare);
    let beside = "the broken node goes by two new stores";
    assert_eq!(has, [NEW_TWO, (2, it.store())], "{beside}");

    let (mut it, (_, take), has) = late(Variant::Correct);
    let beside = "node 1 takes a store that was decided on by an older list";
    assert_eq!(has, [NEW_TWO, OLD_THREE], "{beside}");

    // The no begins the questions of node 3 anew, and it gets its place beside the new node 2 once that is settled.
    it.asks();
    let old = Take::decode(&take).expect("it reads").question;
    let asks = it.way.iter();
    let asks: Vec<_> = asks
        .map(|(_, (head, body))| (head.kind, asked(body)))
        .collect();
    let anew = asks
        .iter()
        .all(|(kind, number)| *kind == Kind::Ask && number.is_some_and(|number| number != old));
    let on = "node 3 asks on by the question of the `Take` that was refused";
    assert!(asks.len() == 2 && anew, "{on}: {asks:?}, that was {old}");
    let now = it.now();
    let two = it.members.get_mut(&2).expect("a member");
    two.counts(Some((0, None)), now);
    it.goes(1);
}
