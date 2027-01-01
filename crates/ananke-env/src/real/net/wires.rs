//! What the sockets do on wires that two machines have and one does not: an address that leads nowhere, a cut
//! without a word, and a side that does not read (D-328).

use std::sync::atomic::AtomicBool;

use super::*;
use crate::{Environment, RealEnv};

const MIB: usize = 1 << 20;

fn at(text: &str) -> SocketAddr {
    text.parse().expect("an address")
}

async fn within<T>(seconds: u64, what: impl Future<Output = T>) -> Option<T> {
    tokio::time::timeout(Duration::from_secs(seconds), what)
        .await
        .ok()
}

/// A wire between the sockets that dial `at` and the one at the other end, as a router makes it.
///
/// While it is `cut` it takes all that comes and passes nothing on, without a word to either side. A connection
/// that has lost something so passes nothing any more: that router has forgotten it. And the address that a
/// client has on its own network is nobody's here. This machine has one network, so the wire puts the address
/// of nobody into what a connection begins with.
struct Wire {
    at: SocketAddr,
    cut: Arc<AtomicBool>,
}

impl Wire {
    async fn to(to: SocketAddr, hides: bool) -> Self {
        let listener = TcpListener::bind(at("127.0.0.1:0")).await.expect("bound");
        let here = listener.local_addr().expect("an address");
        let cut = Arc::new(AtomicBool::new(false));
        let is_cut = cut.clone();
        tokio::spawn(async move {
            loop {
                let (mut near, _) = listener.accept().await.expect("a connection");
                let mut far = TcpStream::connect(to).await.expect("the other end");
                if hides {
                    let (id, hello) = read_frame(&mut near).await.expect("the first frame");
                    let hello = String::from_utf8_lossy(&hello).into_owned();
                    let last = hello.split(' ').next_back().expect("a word");
                    let hello = match last.parse::<SocketAddr>() {
                        Ok(_) => hello.replace(last, "127.0.0.1:1"),
                        Err(_) => hello,
                    };
                    let passed = write_frame(&mut far, id, hello.as_bytes()).await;
                    passed.expect("passed on");
                }
                let forgotten = Arc::new(AtomicBool::new(false));
                let (near_in, near_out) = near.into_split();
                let (far_in, far_out) = far.into_split();
                for (from, to) in [(near_in, far_out), (far_in, near_out)] {
                    tokio::spawn(passes(from, to, is_cut.clone(), forgotten.clone()));
                }
            }
        });
        Self { at: here, cut }
    }
}

async fn passes(
    mut from: tokio::net::tcp::OwnedReadHalf,
    mut to: tokio::net::tcp::OwnedWriteHalf,
    cut: Arc<AtomicBool>,
    forgotten: Arc<AtomicBool>,
) {
    let mut part = vec![0; 1 << 16];
    while let Ok(len @ 1..) = from.read(&mut part).await {
        if cut.load(Ordering::SeqCst) {
            forgotten.store(true, Ordering::SeqCst);
        }
        if !forgotten.load(Ordering::SeqCst) && to.write_all(&part[..len]).await.is_err() {
            break;
        }
    }
    if forgotten.load(Ordering::SeqCst) {
        // Nor does it pass on that one side has closed.
        std::future::pending::<()>().await;
    }
}

/// The bytes that wait at `sock` for `to`.
fn waits_for(sock: &RealSocket, to: SocketAddr) -> usize {
    let peers = sock.inner.shared.peers();
    let frames = peers[&to].frames();
    let waiting = frames.waiting.iter().map(|(_, frame)| frame.len()).sum();
    assert_eq!(frames.bytes, waiting, "the count and what waits");
    waiting
}

/// The frames that wait at `sock` for somebody to take them.
fn waits_at(sock: &RealSocket) -> usize {
    sock.inner.inbound.try_lock().expect("nobody reads").len()
}

/// How many others `sock` keeps something for.
fn keeps(sock: &RealSocket) -> usize {
    sock.inner.shared.peers().len()
}

#[test]
fn a_client_that_cannot_be_dialled_is_answered() {
    RealEnv::run(|env| async move {
        let node = env.net().bind(at("127.0.0.1:0")).await.expect("a node");
        let wire = Wire::to(node.local_addr(), true).await;
        let client = env.net().bind(NO_ADDRESS).await.expect("a client");
        client.send(wire.at, "ping".into()).await.expect("sent");
        let (from, question) = within(10, node.recv())
            .await
            .expect("the question does not arrive")
            .expect("a question");
        assert_eq!(question, "ping");
        node.send(from, "pong".into()).await.expect("sent");
        let (by, answer) = within(10, client.recv())
            .await
            .expect("a client that cannot be dialled gets no answer")
            .expect("an answer");
        assert_eq!((by, &answer[..]), (wire.at, &b"pong"[..]));
    });
}

#[test]
fn clients_that_are_gone_leave_nothing_behind() {
    RealEnv::run(|env| async move {
        let node = env.net().bind(at("127.0.0.1:0")).await.expect("a node");
        for _ in 0..20 {
            let client = env.net().bind(NO_ADDRESS).await.expect("a client");
            let to = node.local_addr();
            client.send(to, "ping".into()).await.expect("sent");
            let (from, _) = node.recv().await.expect("a question");
            node.send(from, "pong".into()).await.expect("sent");
            let answer = within(10, client.recv()).await.expect("no answer");
            answer.expect("an answer");
        }
        let gone = async {
            while keeps(&node) > 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        let gone = within(10, gone).await;
        let left = keeps(&node);
        assert!(
            gone.is_some(),
            "the node keeps something for {left} clients that are gone"
        );
    });
}

#[test]
fn after_a_cut_without_a_word_a_frame_arrives_within_seconds() {
    RealEnv::run(|env| async move {
        let (one, two) = (at("127.0.0.1:0"), at("127.0.0.1:0"));
        let one = env.net().bind(one).await.expect("a socket");
        let two = env.net().bind(two).await.expect("a socket");
        let wire = Wire::to(two.local_addr(), false).await;
        one.send(wire.at, "before".into()).await.expect("sent");
        let (_, frame) = two.recv().await.expect("a frame");
        assert_eq!(frame, "before");
        wire.cut.store(true, Ordering::SeqCst);
        let sends = |what: &'static str| {
            let (one, to) = (one.clone(), wire.at);
            async move {
                loop {
                    one.send(to, what.into()).await.expect("sent");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
        };
        assert!(within(20, sends("during")).await.is_none());
        wire.cut.store(false, Ordering::SeqCst);
        let healed = tokio::time::Instant::now();
        let arrives = async {
            tokio::select! {
                () = sends("after") => unreachable!("it goes on"),
                frame = two.recv() => frame.expect("a frame"),
            }
        };
        let arrived = within(10, arrives).await;
        let after = healed.elapsed();
        eprintln!("a frame after {after:?}: {}", arrived.is_some());
        assert!(
            arrived.is_some(),
            "no frame has arrived ten seconds after the end of the cut"
        );
    });
}

#[test]
fn what_waits_for_one_that_does_not_read_is_bounded_in_bytes() {
    RealEnv::run(|env| async move {
        let sock = env.net().bind(at("127.0.0.1:0")).await.expect("a socket");
        let silent = TcpListener::bind(at("127.0.0.1:0")).await.expect("bound");
        let to = silent.local_addr().expect("an address");
        let long = Bytes::from(vec![0; MIB]);
        for _ in 0..1000 {
            sock.send(to, long.clone()).await.expect("sent");
        }
        let waits = waits_for(&sock, to) / MIB;
        assert!(waits <= 32, "{waits} MiB wait for one that does not read");
        // The longest frame has room as well.
        let longest = Bytes::from(vec![0; MAX_FRAME_LEN]);
        sock.send(to, longest).await.expect("sent");
        let waits = waits_for(&sock, to) / MIB;
        assert!(waits <= 32, "{waits} MiB wait with the longest frame");
        let peers = sock.inner.shared.peers();
        let last = peers[&to]
            .frames()
            .waiting
            .back()
            .map(|(_, frame)| frame.len());
        assert_eq!(last, Some(MAX_FRAME_LEN), "the longest frame has no room");
    });
}

#[test]
fn what_waits_at_a_socket_that_nobody_reads_is_bounded_in_bytes() {
    RealEnv::run(|env| async move {
        let reader = env.net().bind(at("127.0.0.1:0")).await.expect("a socket");
        let sock = env.net().bind(at("127.0.0.1:0")).await.expect("a socket");
        let long = Bytes::from(vec![0; MIB]);
        let mut waited = (0, 0);
        // Ten times as many as have room, and fewer at a time than wait to go out.
        for sent in 0..320 {
            sock.send(reader.local_addr(), long.clone())
                .await
                .expect("sent");
            let gone = async {
                while waits_for(&sock, reader.local_addr()) > 16 * MIB {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            };
            waited = (waits_at(&reader), sent);
            if within(2, gone).await.is_none() {
                break;
            }
        }
        let (waits, sent) = waited;
        assert!(
            waits <= 32,
            "{waits} MiB wait at a socket that nobody reads, of {sent} sent"
        );
    });
}

#[test]
fn a_socket_is_known_by_its_address_and_not_by_where_it_listens() {
    RealEnv::run(|env| async move {
        let other = env.net().bind(at("127.0.0.1:0")).await.expect("a socket");
        let known = at("10.0.0.1:7101");
        let sock = env.net().bind_known(at("0.0.0.0:0"), known).await;
        let sock = sock.expect("a socket");
        assert_eq!(sock.local_addr(), known);
        let to = other.local_addr();
        sock.send(to, "here".into()).await.expect("sent");
        let (from, _) = other.recv().await.expect("a frame");
        assert_eq!(from, known, "the answer goes to where the others know it");
    });
}

/// A connection that the test has dialled itself, with `hello` as its first words, and what comes back first.
async fn dialled(to: SocketAddr, hello: &str) -> (TcpStream, io::Result<u32>) {
    let mut stream = TcpStream::connect(to).await.expect("a connection");
    let hello = write_frame(&mut stream, MessageId::new(0), hello.as_bytes());
    hello.await.expect("said");
    let first = stream.read_u32().await;
    (stream, first)
}

/// How many seconds it takes until the other side of `stream` closes it, which has to be.
async fn closes(stream: &mut TcpStream) -> f32 {
    let from = tokio::time::Instant::now();
    let end = async { while stream.read_u8().await.is_ok() {} };
    let ended = within(15, end).await;
    assert!(ended.is_some(), "a silent connection is still open");
    from.elapsed().as_secs_f32()
}

#[test]
fn a_connection_on_which_nothing_comes_is_closed_from_both_ends() {
    RealEnv::run(|env| async move {
        let sock = env.net().bind(at("127.0.0.1:0")).await.expect("a socket");
        // One that has dialled in, and is silent from then on.
        let (mut silent, first) = dialled(sock.local_addr(), "ananke-net 2 dials").await;
        assert_eq!(first.expect("an answer"), HERE);
        let after = closes(&mut silent).await;
        assert!((4.0..8.0).contains(&after), "closed after {after} seconds");
        assert_eq!(keeps(&sock), 0, "and it is forgotten");
        // One that this socket dials, and that says once that it is there.
        let other = TcpListener::bind(at("127.0.0.1:0")).await.expect("bound");
        let to = other.local_addr().expect("an address");
        sock.send(to, "one".into()).await.expect("sent");
        let (mut silent, _) = other.accept().await.expect("a connection");
        silent.write_u32(HERE).await.expect("said");
        let after = closes(&mut silent).await;
        assert!((4.0..8.0).contains(&after), "closed after {after} seconds");
    });
}

#[test]
fn one_that_is_busy_for_longer_than_a_silence_loses_nothing() {
    RealEnv::run(|env| async move {
        let busy = env.net().bind(at("127.0.0.1:0")).await.expect("a socket");
        let sock = env.net().bind(at("127.0.0.1:0")).await.expect("a socket");
        let to = busy.local_addr();
        // As much as has room at both, so that some of it waits on the way.
        for number in 0..50_u8 {
            let frame = vec![number; MIB];
            sock.send(to, frame.into()).await.expect("sent");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        tokio::time::sleep(SILENCE + Duration::from_secs(3)).await;
        for number in 0..50_u8 {
            let frame = within(10, busy.recv()).await;
            let (_, frame) = frame.expect("a frame is lost").expect("a frame");
            assert_eq!(frame[0], number, "a frame is lost");
        }
    });
}

#[test]
fn a_frame_that_comes_slowly_is_no_silence() {
    RealEnv::run(|env| async move {
        let sock = env.net().bind(at("127.0.0.1:0")).await.expect("a socket");
        let hello = "ananke-net 2 at 127.0.0.1:7";
        let (mut stream, _) = dialled(sock.local_addr(), hello).await;
        stream.write_u32(8).await.expect("a length");
        stream.write_u64(1).await.expect("an id");
        for part in 0..8 {
            tokio::time::sleep(Duration::from_secs(1)).await;
            // It fails once the other side has given the connection up, and then the frame does not arrive.
            let _ = stream.write_u8(part).await;
        }
        let frame = within(5, sock.recv()).await;
        let (from, frame) = frame.expect("the slow frame is lost").expect("a frame");
        let whole = [0, 1, 2, 3, 4, 5, 6, 7];
        assert_eq!((from, &frame[..]), (at("127.0.0.1:7"), &whole[..]));
    });
}

#[test]
fn a_program_of_before_is_not_understood_and_that_is_said() {
    RealEnv::run(|env| async move {
        let sock = env.net().bind(at("127.0.0.1:0")).await.expect("a socket");
        // It began with its address alone.
        let (_, first) = dialled(sock.local_addr(), "127.0.0.1:7").await;
        let first = first.map_err(|error| error.kind());
        assert_eq!(first, Err(io::ErrorKind::UnexpectedEof), "closed at once");
        // It closes a connection whose first words are no address.
        let before = TcpListener::bind(at("127.0.0.1:0")).await.expect("bound");
        let to = before.local_addr().expect("an address");
        let closes = async {
            let (mut stream, _) = before.accept().await.expect("a connection");
            let (_, hello) = read_frame(&mut stream).await.expect("the first words");
            assert!(
                std::str::from_utf8(&hello).is_ok_and(|text| text.parse::<SocketAddr>().is_err())
            );
        };
        let (dialled, ()) = tokio::join!(dial(to, at("127.0.0.1:8")), closes);
        let error = dialled.expect_err("no connection").to_string();
        assert!(error.contains("no node of this version"), "{error}");
    });
}
