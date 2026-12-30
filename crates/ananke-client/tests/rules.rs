//! What the client sends, and what it makes of the answers, against two servers that the test plays (D-300).

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_client::{Client, ClientConfig, Failed, Reason, TRY, Variant};
use ananke_env::sim::{Sim, SimConfig, SimEnv};
use ananke_env::{Clock, Environment, Network, RangeState, Socket};
use ananke_raft::apply::{Command, Outcome, SplitRefusal, user_key};
use ananke_raft::client::{Reply, Response};
use ananke_raft::types::ServerId;
use ananke_shard::client::{MAX_KEY_LEN, RangedRequest, RangedResponse};
use ananke_shard::descriptor::RangeDescriptor;
use ananke_shard::range::RangeId;
use bytes::Bytes;

const META: u64 = 1;
const RANGE: u64 = 2;
const PATIENCE: Duration = Duration::from_secs(3);

fn addr(id: u64) -> SocketAddr {
    SocketAddr::from(([10, 0, 0, u8::try_from(id).expect("small")], 7_000))
}

/// Range `range` at `generation`, from the key `start` to the end of all texts.
fn range(range: u64, generation: u64, start: &str) -> RangeDescriptor {
    RangeDescriptor {
        range: RangeId(range),
        generation,
        since: 0,
        start: user_key(start.as_bytes()),
        end: user_key(&[0xff]),
        voters: vec![ServerId(1), ServerId(2)],
        state: RangeState::Live,
    }
}

/// The meta range, whose keys are no user's.
fn meta() -> RangeDescriptor {
    RangeDescriptor {
        start: Bytes::new(),
        end: user_key(b""),
        ..range(META, 1, "")
    }
}

fn found(descriptor: &RangeDescriptor) -> Option<Reply> {
    Some(Reply::Outcome(Outcome::Value(Some(descriptor.encode()))))
}

const DONE: Option<Reply> = Some(Reply::Outcome(Outcome::Done));

/// A put that arrived: the server, its number, and the range that it named.
type Put = (u64, u64, u64);

/// What a server says to a request, and after how long. `puts` has those that came before this one.
type Says = fn(server: u64, asked: &RangedRequest, puts: &[Put]) -> (Duration, Option<Reply>);

/// Who leads and where the key is, for a test that is about something else: server 1 leads both ranges.
fn leads(server: u64, asked: &RangedRequest) -> Option<Reply> {
    match &asked.request.command {
        Command::DescribeRange if server != 1 => Some(Reply::NotLeader {
            leader: Some(ServerId(1)),
        }),
        Command::DescribeRange if asked.range.get() == META => found(&meta()),
        Command::DescribeRange | Command::Lookup { .. } => found(&range(RANGE, 1, "")),
        _ => None,
    }
}

fn at_once(reply: Option<Reply>) -> (Duration, Option<Reply>) {
    (Duration::ZERO, reply)
}

async fn server(env: SimEnv, id: u64, says: Says, puts: Arc<Mutex<Vec<Put>>>) {
    let sock = Arc::new(env.net().bind(addr(id)).await.expect("bound"));
    loop {
        let (from, bytes) = sock.recv().await.expect("a request");
        let asked = RangedRequest::decode(bytes).expect("a request");
        let (after, reply) = {
            let mut puts = puts.lock().expect("no panic");
            let said = says(id, &asked, &puts);
            if matches!(asked.request.command, Command::Put { .. }) {
                puts.push((id, asked.request.seq, asked.range.get()));
            }
            said
        };
        if let Some(reply) = reply {
            let response = Response {
                client: asked.request.client,
                seq: asked.request.seq,
                reply,
            };
            let range = asked.range;
            let answer = RangedResponse { range, response }.encode();
            // A late answer holds up no other.
            let (sock, clock) = (sock.clone(), env.clone());
            env.spawn("answer", async move {
                clock.clock().sleep(after).await;
                sock.send(from, answer).await.expect("sent");
            });
        }
    }
}

/// Runs `ask` on a client of the two servers. What it gives, and the puts that arrived.
fn run<T: Send + 'static, F: Future<Output = T> + Send + 'static>(
    seed: u64,
    variant: Variant,
    says: Says,
    ask: fn(Client<SimEnv>) -> F,
) -> (T, Vec<Put>) {
    run_on(SimConfig::new(seed), variant, says, ask)
}

/// The same on a network that `sim` describes.
fn run_on<T: Send + 'static, F: Future<Output = T> + Send + 'static>(
    sim: SimConfig,
    variant: Variant,
    says: Says,
    ask: fn(Client<SimEnv>) -> F,
) -> (T, Vec<Put>) {
    let mut sim = Sim::new(sim);
    let (puts, ended) = (Arc::new(Mutex::new(Vec::new())), Arc::new(Mutex::new(None)));
    for id in 1..=2 {
        let node = sim.add_node();
        let env = sim.env(node);
        env.clone()
            .spawn("server", server(env, id, says, puts.clone()));
    }
    let node = sim.add_node();
    let (env, tell) = (sim.env(node), ended.clone());
    env.clone().spawn("client", async move {
        let servers = vec![(ServerId(1), addr(1)), (ServerId(2), addr(2))];
        let config = ClientConfig {
            patience: PATIENCE,
            variant,
            ..ClientConfig::new(addr(3), servers)
        };
        let client = Client::new(env, config).await.expect("a socket");
        let got = ask(client).await;
        *tell.lock().expect("no panic") = Some(got);
    });
    sim.run_for(2 * PATIENCE);
    let got = ended.lock().expect("no panic").take();
    let puts = puts.lock().expect("no panic").clone();
    (got.expect("the operation ends within its patience"), puts)
}

async fn put(mut client: Client<SimEnv>) -> Result<(), Failed> {
    client.put("k".into(), "v".into()).await
}

async fn get(mut client: Client<SimEnv>) -> Result<Option<Bytes>, Failed> {
    client.get("k".into()).await
}

/// The number that is the key's value, for a test whose servers answer a read with the number of its request.
async fn number(client: &mut Client<SimEnv>) -> u64 {
    let value = client.get("k".into()).await.expect("read");
    let value = value.expect("a value");
    let value = std::str::from_utf8(&value).expect("a text");
    value.parse().expect("a number")
}

/// Seeds enough for either server to be the first that is asked.
const SEEDS: std::ops::Range<u64> = 0..20;

#[test]
fn a_write_without_an_answer_is_sent_once() {
    let says: Says = |server, asked, _| at_once(leads(server, asked));
    for seed in SEEDS {
        let (ended, puts) = run(seed, Variant::Correct, says, put);
        assert_eq!((ended, puts.len()), (Err(Failed::Unknown), 1), "{puts:?}");
        let (_, puts) = run(seed, Variant::WritesAgain, says, put);
        assert!(puts.len() > 1, "the known-buggy client sends it again");
    }
}

/// The server that led at first says that it does not. The write was not taken there, and goes to the other
/// one under the number that it has.
#[test]
fn a_write_that_a_server_did_not_take_keeps_its_number() {
    let says: Says = |server, asked, puts| {
        let two = Reply::NotLeader {
            leader: Some(ServerId(2)),
        };
        at_once(match &asked.request.command {
            Command::Put { .. } if server == 1 => Some(two),
            Command::Put { .. } => DONE,
            Command::DescribeRange if !puts.is_empty() && asked.range.get() == RANGE => {
                if server == 1 {
                    Some(two)
                } else {
                    found(&range(RANGE, 1, ""))
                }
            }
            _ => leads(server, asked),
        })
    };
    for seed in SEEDS {
        let (ended, puts) = run(seed, Variant::Correct, says, put);
        assert_eq!(ended, Ok(()));
        let [(1, first, RANGE), (2, second, RANGE)] = puts[..] else {
            panic!("{puts:?}");
        };
        assert_eq!(first, second);
    }
}

/// The range was split, and the key is in the right half. The refusal is final, so the write goes there under
/// a new number.
#[test]
fn a_write_whose_key_has_moved_goes_on_under_a_new_number() {
    let says: Says = |server, asked, puts| {
        let (left, right) = (range(RANGE, 2, "x"), range(3, 2, ""));
        at_once(match &asked.request.command {
            Command::Put { .. } if asked.range.get() == RANGE => Some(Reply::RangeMismatch {
                descriptors: vec![left.encode(), right.encode()],
            }),
            Command::Put { .. } => DONE,
            Command::Lookup { .. } if !puts.is_empty() => found(&right),
            Command::DescribeRange if server == 1 && asked.range.get() == 3 => found(&right),
            _ => leads(server, asked),
        })
    };
    for seed in SEEDS {
        let (ended, puts) = run(seed, Variant::Correct, says, put);
        assert_eq!(ended, Ok(()));
        let [(1, first, RANGE), (1, second, 3)] = puts[..] else {
            panic!("{puts:?}");
        };
        assert_ne!(first, second);
    }
}

/// The refusal of a server without a replica says nothing of the write for good. The client sends it no more.
#[test]
fn a_write_that_can_still_happen_is_not_sent_again() {
    let says: Says = |server, asked, _| {
        at_once(match &asked.request.command {
            Command::Put { .. } => Some(Reply::RangeMismatch {
                descriptors: Vec::new(),
            }),
            _ => leads(server, asked),
        })
    };
    for seed in SEEDS {
        let (ended, puts) = run(seed, Variant::Correct, says, put);
        assert_eq!((ended, puts.len()), (Err(Failed::Unknown), 1), "{puts:?}");
    }
}

/// A server did not take the write, and from then on nobody answers. A copy of it could still be on its way.
#[test]
fn a_write_that_was_sent_and_then_finds_no_leader_is_unknown() {
    let says: Says = |server, asked, puts| {
        at_once(match &asked.request.command {
            Command::Put { .. } => Some(Reply::NotLeader { leader: None }),
            _ if !puts.is_empty() => None,
            _ => leads(server, asked),
        })
    };
    for seed in SEEDS {
        let (ended, puts) = run(seed, Variant::Correct, says, put);
        assert_eq!((ended, puts.len()), (Err(Failed::Unknown), 1), "{puts:?}");
    }
}

/// The network brings each message twice, and the copy can come later. So a refusal of server 1 comes again
/// while server 2 has the write, and it is not the answer of server 2.
#[test]
fn a_refusal_counts_only_from_the_server_that_has_the_write() {
    let says: Says = |server, asked, puts| {
        let two = Reply::NotLeader {
            leader: Some(ServerId(2)),
        };
        match &asked.request.command {
            Command::Put { .. } if server == 1 => at_once(Some(two)),
            Command::Put { .. } => (TRY, DONE),
            Command::DescribeRange if !puts.is_empty() && asked.range.get() == RANGE => {
                at_once(if server == 1 {
                    Some(two)
                } else {
                    found(&range(RANGE, 1, ""))
                })
            }
            _ => at_once(leads(server, asked)),
        }
    };
    for seed in SEEDS {
        let mut sim = SimConfig::new(seed);
        sim.net.p_duplicate = 1.0;
        sim.net.delay_max = TRY / 5;
        let (ended, puts) = run_on(sim, Variant::Correct, says, put);
        // It is sent there once, and arrives twice.
        let at_two = puts.iter().filter(|(server, ..)| *server == 2).count();
        assert_eq!((ended, at_two), (Ok(()), 2), "seed {seed}: {puts:?}");
    }
}

/// Server 1 is still named as the leader and is silent. A write is not sent to it, so it is not done.
#[test]
fn a_write_is_not_sent_where_nobody_leads() {
    let says: Says = |server, asked, _| at_once(leads(server, asked).filter(|_| server != 1));
    for seed in SEEDS {
        let not_done = Err(Failed::NotDone(Reason::NoLeader));
        assert_eq!(
            run(seed, Variant::Correct, says, put),
            (not_done, Vec::new())
        );
    }
}

/// The leader answers no read for a while. The client asks again, and gets the value within its patience.
#[test]
fn a_read_without_an_answer_is_asked_again() {
    let says: Says = |server, asked, _| match &asked.request.command {
        // The first number of an operation is its own, so each read has a higher one than the read before.
        Command::Get { .. } if asked.request.seq < 8 => at_once(None),
        Command::Get { .. } => at_once(Some(Reply::Outcome(Outcome::Value(Some("v".into()))))),
        _ => at_once(leads(server, asked)),
    };
    for seed in SEEDS {
        let (ended, _) = run(seed, Variant::Correct, says, get);
        assert_eq!(ended, Ok(Some("v".into())));
    }
}

/// Each value is the number of the read that it answers. The client has stopped waiting for the first read
/// when its answer comes, and waits for a read of the next operation, whose answer this is not.
#[test]
fn an_answer_to_an_earlier_read_is_not_taken() {
    async fn twice(mut client: Client<SimEnv>) -> (u64, u64) {
        let first = number(&mut client).await;
        (first, number(&mut client).await)
    }
    let says: Says = |server, asked, _| match &asked.request.command {
        // As above, a number below 8 is one of the first operation.
        Command::Get { .. } => {
            let seq = asked.request.seq;
            let value = Outcome::Value(Some(seq.to_string().into()));
            let after = if seq < 8 { 900 } else { 300 };
            (Duration::from_millis(after), Some(Reply::Outcome(value)))
        }
        _ => at_once(leads(server, asked)),
    };
    for seed in SEEDS {
        let ((first, second), _) = run(seed, Variant::Correct, says, twice);
        // The second operation has a number, and its only read has the next one.
        assert_eq!(second, first + 2, "seed {seed}: the second read's answer");
    }
}

/// An answer that comes later than a read would wait is still the write's.
#[test]
fn a_write_waits_for_its_answer_as_long_as_its_patience_lasts() {
    let says: Says = |server, asked, _| match &asked.request.command {
        Command::Put { .. } => (3 * TRY, DONE),
        _ => at_once(leads(server, asked)),
    };
    for seed in SEEDS {
        let (ended, puts) = run(seed, Variant::Correct, says, put);
        assert_eq!((ended, puts.len()), (Ok(()), 1));
    }
}

#[test]
fn what_no_node_takes_is_not_sent() {
    async fn long(mut client: Client<SimEnv>) -> Result<(), Failed> {
        let key = Bytes::from(vec![b'k'; MAX_KEY_LEN + 1]);
        client.put(key, "v".into()).await
    }
    let says: Says = |server, asked, _| {
        at_once(match &asked.request.command {
            Command::Lookup { .. } => Some(Reply::Outcome(Outcome::Value(None))),
            _ => leads(server, asked),
        })
    };
    let not_done = |reason| (Err(Failed::NotDone(reason)), Vec::new());
    assert_eq!(
        run(1, Variant::Correct, says, long),
        not_done(Reason::TooLarge)
    );
    assert_eq!(
        run(1, Variant::Correct, says, put),
        not_done(Reason::NoRange)
    );
}

/// What a node says that is in no cluster yet, and what one of another cluster says.
const NO_MEMBER: Option<Reply> = refused(SplitRefusal::NoMemberYet);
const ANOTHER: Option<Reply> = refused(SplitRefusal::AnotherCluster);
/// Of a server that knows no leader.
const NOBODY: Option<Reply> = Some(Reply::NotLeader { leader: None });

const fn refused(why: SplitRefusal) -> Option<Reply> {
    Some(Reply::Outcome(Outcome::Refused(why)))
}

fn names(leader: u64) -> Option<Reply> {
    let leader = Some(ServerId(leader));
    Some(Reply::NotLeader { leader })
}

/// Server 1 is in no cluster, and server 2 leads. It is not asked for the write, and holds nothing up.
#[test]
fn a_node_without_a_cluster_is_passed_over() {
    let says: Says = |server, asked, _| {
        at_once(match &asked.request.command {
            _ if server == 1 => NO_MEMBER,
            Command::Put { .. } => DONE,
            _ => leads(1, asked),
        })
    };
    for seed in SEEDS {
        let (ended, puts) = run(seed, Variant::Correct, says, put);
        assert_eq!(ended, Ok(()), "{puts:?}");
        assert!(matches!(puts[..], [(2, _, RANGE)]), "{puts:?}");
    }
}

/// Server 1 does not lead and names itself: at its address in the client's list is another node. The client goes
/// on to server 2, which leads, and does not ask the same address until its time is over.
#[test]
fn a_server_that_names_itself_is_passed_over() {
    let says: Says = |server, asked, _| {
        at_once(match &asked.request.command {
            _ if server == 1 => names(1),
            Command::Put { .. } => DONE,
            _ => leads(1, asked),
        })
    };
    for seed in SEEDS {
        let (ended, puts) = run(seed, Variant::Correct, says, put);
        assert_eq!(ended, Ok(()), "{puts:?}");
        assert!(matches!(puts[..], [(2, _, RANGE)]), "{puts:?}");
    }
}

/// Server 1 has said that it leads, and has a new disk when the write comes. A copy can have come there
/// before, to the disk that is gone. So nothing more of it is sent, although server 2 leads now.
#[test]
fn a_write_that_a_node_without_a_cluster_refuses_stays_open() {
    let says: Says = |server, asked, puts| {
        at_once(match &asked.request.command {
            Command::Put { .. } if server == 1 => NO_MEMBER,
            Command::Put { .. } => DONE,
            _ if puts.is_empty() => leads(server, asked),
            _ if server == 1 => NO_MEMBER,
            _ => leads(1, asked),
        })
    };
    for seed in SEEDS {
        let (ended, puts) = run(seed, Variant::Correct, says, put);
        assert_eq!(ended, Err(Failed::Unknown), "it is open: {puts:?}");
        assert!(matches!(puts[..], [(1, _, RANGE)]), "{puts:?}");
    }
}

/// The network brings the write twice. The disk that is gone has the first copy, and its successor refuses
/// the second. The outcome of the first comes after the refusal, and is the write's.
#[test]
fn the_outcome_of_a_write_counts_after_a_node_without_a_cluster_has_refused_it() {
    let says: Says = |server, asked, puts| match &asked.request.command {
        Command::Put { .. } if puts.is_empty() => (TRY, DONE),
        Command::Put { .. } => at_once(NO_MEMBER),
        _ => at_once(leads(server, asked)),
    };
    for seed in SEEDS {
        let mut sim = SimConfig::new(seed);
        sim.net.p_duplicate = 1.0;
        let (ended, puts) = run_on(sim, Variant::Correct, says, put);
        assert_eq!(ended, Ok(()), "the write has happened: {puts:?}");
        let twice = matches!(puts[..], [(1, first, RANGE), (1, second, RANGE)] if first == second);
        assert!(twice, "{puts:?}");
    }
}

/// Server 1 has led, and has a new disk when the second read comes. The client forgets that it leads, and does
/// not ask it until its word is old.
#[test]
fn a_read_goes_on_from_a_leader_whose_disk_is_new() {
    async fn both(mut client: Client<SimEnv>) -> (u64, u64) {
        let first = number(&mut client).await;
        client.put("k".into(), "v".into()).await.expect("written");
        (first, number(&mut client).await)
    }
    let says: Says = |server, asked, puts| {
        at_once(match &asked.request.command {
            Command::Put { .. } => DONE,
            // With the write server 1 has a new disk, and server 2 leads.
            _ if server == 1 && !puts.is_empty() => NO_MEMBER,
            Command::Get { .. } => {
                let number = asked.request.seq.to_string();
                Some(Reply::Outcome(Outcome::Value(Some(number.into()))))
            }
            _ if puts.is_empty() => leads(server, asked),
            _ => leads(1, asked),
        })
    };
    for seed in SEEDS {
        let ((first, second), puts) = run(seed, Variant::Correct, says, both);
        assert!(matches!(puts[..], [(1, _, RANGE)]), "{puts:?}");
        // The write, the read's own number, the read at server 1, who leads (also at server 1, if that is
        // next), and the read.
        let numbers = second - first;
        assert!(
            numbers <= 6,
            "it has not gone on from the old leader at once: {numbers}"
        );
    }
}

/// The write went to a server that did not lead, and then to one without a cluster. In the second case both
/// are the same server.
#[test]
fn a_write_that_went_out_twice_stays_open_at_a_node_without_a_cluster() {
    let two: Says = |server, asked, puts| {
        at_once(match &asked.request.command {
            Command::Put { .. } if server == 1 => names(2),
            Command::Put { .. } => NO_MEMBER,
            _ if puts.len() > 1 => NO_MEMBER,
            _ if puts.is_empty() => leads(server, asked),
            _ if server == 1 => names(2),
            _ => leads(1, asked),
        })
    };
    let same: Says = |server, asked, puts| {
        at_once(match &asked.request.command {
            Command::Put { .. } if puts.is_empty() => names(1),
            Command::Put { .. } => NO_MEMBER,
            _ if puts.len() > 1 => NO_MEMBER,
            _ => leads(server, asked),
        })
    };
    for (says, last) in [(two, 2), (same, 1)] {
        for seed in SEEDS {
            let (ended, puts) = run(seed, Variant::Correct, says, put);
            assert_eq!(ended, Err(Failed::Unknown), "it is open: {puts:?}");
            let [(1, first, RANGE), (at, second, RANGE)] = puts[..] else {
                panic!("{puts:?}");
            };
            assert_eq!((at, first), (last, second));
        }
    }
}

/// The write's second copy finds server 1 with a new disk, and is refused while server 2 has the write. That
/// is neither the write's outcome nor the answer of server 2, which does not lead at first and then does: the
/// client goes on from that answer.
#[test]
fn a_late_refusal_of_a_node_without_a_cluster_counts_for_nothing() {
    let says: Says = |server, asked, puts| match &asked.request.command {
        // The network brings each send twice.
        Command::Put { .. } if server == 2 => {
            let copies = puts.iter().filter(|(at, ..)| *at == 2).count();
            (TRY, if copies < 2 { names(2) } else { DONE })
        }
        Command::Put { .. } if puts.iter().any(|(at, ..)| *at == 1) => (TRY / 2, NO_MEMBER),
        Command::Put { .. } => at_once(names(2)),
        Command::DescribeRange if !puts.is_empty() && asked.range.get() == RANGE => {
            at_once(if server == 1 {
                names(2)
            } else {
                leads(1, asked)
            })
        }
        _ => at_once(leads(server, asked)),
    };
    for seed in SEEDS {
        let mut sim = SimConfig::new(seed);
        sim.net.p_duplicate = 1.0;
        sim.net.delay_max = TRY / 5;
        let (ended, puts) = run_on(sim, Variant::Correct, says, put);
        assert_eq!(ended, Ok(()), "the late refusal counted: {puts:?}");
    }
}

/// Nothing was sent, and the last refusal says why. A silent server beside it says nothing. A server of
/// another cluster stays the reason, whatever the others say after it.
#[test]
fn what_is_not_done_says_that_no_cluster_takes_it() {
    let none: Says = |_, _, _| at_once(NO_MEMBER);
    let another: Says = |server, _, _| at_once(if server == 1 { ANOTHER } else { None });
    let beside_a_follower: Says =
        |server, _, _| at_once(if server == 1 { ANOTHER } else { NOBODY });
    let beside_one_that_waits: Says =
        |server, _, _| at_once(if server == 1 { ANOTHER } else { NO_MEMBER });
    for (says, why) in [
        (none, Reason::NoMemberYet),
        (another, Reason::AnotherCluster),
        (beside_a_follower, Reason::AnotherCluster),
        (beside_one_that_waits, Reason::AnotherCluster),
    ] {
        for seed in SEEDS {
            let (ended, puts) = run(seed, Variant::Correct, says, put);
            assert_eq!((ended, puts.len()), (Err(Failed::NotDone(why)), 0));
            let (ended, _) = run(seed, Variant::Correct, says, get);
            assert_eq!(ended, Err(Failed::NotDone(why)));
        }
    }
}
