//! The wires between three real nodes, which a test cuts (D-333).
//!
//! Each node listens elsewhere than where the others dial it. What they dial is a wire of the test
//! ([`ananke_env::Wire`]), which hears from the first words of a connection who dials. A node sends on the connection
//! that it has dialled itself, so what goes from one node to another has a wire of its own. The clients dial each node
//! where it listens, and nothing stands between.
//!
//! Such a wire can lose what it takes, and no more. So one that ends its connections is made anew at its address. That
//! ends those of the third node to the same one too, which has to dial again. One that is slow leads to [`hands_on`].

use std::collections::BTreeMap;
use std::io;
use std::net::SocketAddr;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use ananke_env::{Clock, Either, Environment, Instant, Lock, Network, RealEnv, Socket, Wire, race};
use bytes::Bytes;

use crate::support::{addresses, read, write};
use crate::three::{Ground, Node, three};

/// What a wire does with what one node sends to another.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Way {
    Whole,
    /// It takes everything and nothing goes on. Neither side is told.
    Silent,
    /// Every connection ends at once, and each new one after its first words.
    Closed,
    /// Each message comes so much later.
    Slow(Duration),
}

/// What is between three nodes: first from which, then to which.
pub type Ways = [[Way; 3]; 3];

pub const WHOLE: Ways = [[Way::Whole; 3]; 3];

/// What the wire to one node does with what each of the three sends there.
struct Rules {
    ways: Mutex<[Way; 3]>,
    /// How much was lost, closed or late.
    cut: Arc<AtomicU64>,
}

impl Rules {
    fn ways(&self) -> MutexGuard<'_, [Way; 3]> {
        self.ways.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The wire to one node.
struct Line {
    rules: Arc<Rules>,
    /// It ends each of its connections when it goes.
    wire: Option<Wire>,
    /// It ends [`hands_on`].
    over: Arc<AtomicBool>,
}

pub struct Wires {
    /// Where the others dial each node, and where it listens.
    ends: Vec<(SocketAddr, SocketAddr)>,
    lines: Vec<Line>,
    cut: Arc<AtomicU64>,
    _ports: Lock,
}

/// Three nodes on empty disks, and whole wires between them. The address of each [`Node`] is the one where it listens.
pub fn on_wires() -> (Vec<Node>, Ground, Wires) {
    let (mut nodes, ground) = three("");
    let (listens, ports) = addresses();
    let ends: Vec<_> = nodes.iter().map(|node| node.addr).zip(listens).collect();
    for (node, (_, listens)) in nodes.iter_mut().zip(&ends) {
        let file = node.dir.join("node.toml");
        write(&file, format!("listen = \"{listens}\"\n{}", read(&file)));
        node.addr = *listens;
    }
    let cut = Arc::default();
    let line = |to: usize| line(&ends, to, ends[to].1, [Way::Whole; 3], &cut).expect("a wire");
    let lines = (0..3).map(line).collect();
    let wires = Wires {
        ends,
        lines,
        cut,
        _ports: ports,
    };
    (nodes, ground, wires)
}

/// A wire to node `to`, which ends at `leads`.
fn line(
    ends: &[(SocketAddr, SocketAddr)],
    to: usize,
    leads: SocketAddr,
    ways: [Way; 3],
    cut: &Arc<AtomicU64>,
) -> io::Result<Line> {
    let (ways, cut) = (Mutex::new(ways), cut.clone());
    let rules = Arc::new(Rules { ways, cut });
    let words = |(known, _): &(SocketAddr, SocketAddr)| format!(" at {known}");
    let (words, now): (Vec<_>, _) = (ends.iter().map(words).collect(), rules.clone());
    let lets = move |hello: &str| {
        // A client says no address, and nobody cuts it.
        let from = words.iter().position(|words| hello.ends_with(words));
        let way = from.map_or(Way::Whole, |from| now.ways()[from]);
        if matches!(way, Way::Silent | Way::Closed) {
            now.cut.fetch_add(1, Ordering::Relaxed);
        }
        match way {
            Way::Silent => None,
            // A node ends a connection that begins so, and the wire passes that on.
            Way::Closed => Some("closed".to_owned()),
            Way::Whole | Way::Slow(_) => Some(hello.to_owned()),
        }
    };
    Ok(Line {
        rules,
        wire: Some(Wire::new(ends[to].0, leads, lets)?),
        over: Arc::default(),
    })
}

impl Wires {
    /// How much was lost, closed or late on all of them.
    pub fn cut(&self) -> u64 {
        self.cut.load(Ordering::Relaxed)
    }

    /// The wires are as `ways` says when this returns. What is cut then lets nothing through that is sent from now on.
    pub async fn become_so(&mut self, env: &RealEnv, ways: &Ways) {
        for to in 0..3 {
            let ways = [ways[0][to], ways[1][to], ways[2][to]];
            let slow = |way: &Way| matches!(way, Way::Slow(_));
            let old = &mut self.lines[to];
            let were = *old.rules.ways();
            let ends = |(way, was): (&Way, &Way)| {
                way != was && (*way == Way::Closed || slow(way) || slow(was))
            };
            if !ways.iter().zip(&were).any(ends) {
                *old.rules.ways() = ways;
                continue;
            }
            // Until all its connections have ended, the old one loses what comes.
            *old.rules.ways() = [Way::Silent; 3];
            old.over.store(true, Ordering::Relaxed);
            drop(old.wire.take());
            let mut leads = self.ends[to].1;
            let mut late = None;
            if ways.iter().any(slow) {
                let any = "127.0.0.1:0".parse().expect("an address");
                let takes = env.net().bind(any).await.expect("a socket");
                late = Some((takes.local_addr(), takes, leads));
                leads = late.as_ref().expect("made").0;
            }
            let new = loop {
                match line(&self.ends, to, leads, ways, &self.cut) {
                    Ok(new) => break new,
                    // The thread of the old one has the address for another moment.
                    Err(error) if error.kind() == io::ErrorKind::AddrInUse => {}
                    Err(error) => panic!("a wire to node {}: {error}", to + 1),
                }
                env.clock().sleep(Duration::from_millis(1)).await;
            };
            if let Some((_, takes, listens)) = late {
                let known = self.ends.iter().map(|(known, _)| *known).collect();
                let (rules, over) = (new.rules.clone(), new.over.clone());
                let hands = hands_on(env.clone(), takes, listens, known, rules, over);
                env.spawn("slow wire", hands);
            }
            self.lines[to] = new;
        }
    }
}

/// Takes what comes for the node that `listens`, and hands each message on after the time that the wire of its sender
/// takes. It says that it is who has sent it, one of `known`. What it still has at its end is lost.
async fn hands_on(
    env: RealEnv,
    takes: impl Socket,
    listens: SocketAddr,
    known: Vec<SocketAddr>,
    rules: Arc<Rules>,
    over: Arc<AtomicBool>,
) {
    let any = "127.0.0.1:0".parse().expect("an address");
    let mut gives = Vec::new();
    for known in &known {
        gives.push(env.net().bind_known(any, *known).await.expect("a socket"));
    }
    let (mut waits, mut count) = (BTreeMap::<(Instant, u64), _>::new(), 0);
    while !over.load(Ordering::Relaxed) {
        let now = env.clock().now();
        while let Some(first) = waits.first_entry().filter(|first| first.key().0 <= now) {
            let (from, message): (usize, Bytes) = first.remove();
            // A message that has come is not too long to go on, and nothing else can fail here.
            let _ = gives[from].send(listens, message).await;
        }
        let look = now + Duration::from_millis(20);
        let next = waits
            .first_key_value()
            .map_or(look, |((at, _), _)| look.min(*at));
        let comes = pin!(takes.recv());
        let next = pin!(env.clock().sleep_until(next));
        if let Either::Left(Ok((from, message))) = race(&env, comes, next).await {
            let Some(from) = known.iter().position(|known| *known == from) else {
                continue;
            };
            let late = match rules.ways()[from] {
                Way::Slow(late) => late,
                _ => Duration::ZERO,
            };
            rules
                .cut
                .fetch_add(u64::from(!late.is_zero()), Ordering::Relaxed);
            count += 1;
            waits.insert((env.clock().now() + late, count), (from, message));
        }
    }
}
