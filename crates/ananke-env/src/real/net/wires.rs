//! What the sockets do on wires that two machines have and one does not: an address that leads nowhere, a cut
//! without a word, and a side that does not read (D-328).

use std::collections::BTreeSet;
use std::io::{BufRead, BufReader, Read};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::AtomicBool;

use tracing::Level;

use super::super::log::Log;
use super::*;
use crate::{Environment, RealEnv, Watch};

const MIB: usize = 1 << 20;

fn at(text: &str) -> SocketAddr {
    text.parse().expect("an address")
}

async fn within<T>(seconds: u64, what: impl Future<Output = T>) -> Option<T> {
    tokio::time::timeout(Duration::from_secs(seconds), what)
        .await
        .ok()
}

/// A wire to `to` where the address that a client has on its own network is nobody's. This machine has one network, so
/// the wire puts the address of nobody into what a connection begins with.
fn hides(to: SocketAddr) -> Wire {
    let lets = |hello: &str| {
        let last = hello.split(' ').next_back()?;
        let nobody = match last.parse::<SocketAddr>() {
            Ok(_) => hello.replace(last, "127.0.0.1:1"),
            Err(_) => hello.to_owned(),
        };
        Some(nobody)
    };
    Wire::new(at("127.0.0.1:0"), to, lets).expect("a wire")
}

/// What a socket traces, a line for each event.
type Lines = Arc<Mutex<Vec<String>>>;

/// How many of `lines` have each of `words`.
fn told(lines: &Lines, words: &[&str]) -> usize {
    let lines = lines.lock().expect("lines");
    let has = |line: &&String| words.iter().all(|word| line.contains(word));
    lines.iter().filter(has).count()
}

/// Runs `test` on one thread, as a node runs, and has what it traces but the frames that are sent.
fn traced<Fut: Future<Output = ()>>(test: impl FnOnce(RealEnv, Lines) -> Fut) {
    let lines = Lines::default();
    let kept = lines.clone();
    let say = move |_: Level, text: &str| {
        if !text.starts_with("MessageSent") {
            kept.lock().expect("lines").push(text.to_owned());
        }
    };
    let most = Level::TRACE;
    let log = Log { most, say };
    tracing::subscriber::with_default(log, || on_one_thread(|env| test(env, lines)));
}

fn on_one_thread<Fut: Future>(test: impl FnOnce(RealEnv) -> Fut) -> Fut::Output {
    let long = Duration::from_secs(3_600);
    let watch = Watch {
        disk_call: long,
        step: long,
        exit_code: 1,
    };
    RealEnv::run_on_one_thread(watch, test).expect("a thread for the watch")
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
        let wire = hides(node.local_addr());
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
        let cut = Arc::new(AtomicBool::new(false));
        let is_cut = cut.clone();
        let lets = move |hello: &str| (!is_cut.load(Ordering::SeqCst)).then(|| hello.to_owned());
        let wire = Wire::new(at("127.0.0.1:0"), two.local_addr(), lets).expect("a wire");
        one.send(wire.at, "before".into()).await.expect("sent");
        let (_, frame) = two.recv().await.expect("a frame");
        assert_eq!(frame, "before");
        cut.store(true, Ordering::SeqCst);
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
        cut.store(false, Ordering::SeqCst);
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

#[test]
fn a_socket_reaches_itself_where_its_address_leads_nowhere() {
    RealEnv::run(|env| async move {
        // An address for documentation (RFC 5737). No machine has it.
        let known = at("192.0.2.1:7101");
        let sock = env.net().bind_known(at("127.0.0.1:0"), known).await;
        let sock = sock.expect("a socket");
        sock.send(known, "to itself".into()).await.expect("sent");
        let frame = within(10, sock.recv()).await;
        let (from, frame) = frame
            .expect("a socket does not reach itself")
            .expect("a frame");
        assert_eq!((from, &frame[..]), (known, &b"to itself"[..]));
    });
}

#[test]
fn what_a_socket_sends_to_itself_has_the_room_of_what_comes() {
    traced(|env, lines| async move {
        let sock = env.net().bind(at("127.0.0.1:0")).await.expect("a socket");
        let own = sock.local_addr();
        for number in 0..40_u8 {
            let frame = vec![number; MIB];
            sock.send(own, frame.into()).await.expect("sent");
        }
        let waits = waits_at(&sock);
        assert_eq!(waits, 32, "{waits} MiB of its own wait at a socket");
        let dropped = told(&lines, &["MessageDropped", "reason: QueueFull"]);
        assert_eq!(dropped, 8, "what has no room is traced");
        // What is read makes room again.
        for _ in 0..32 {
            sock.recv().await.expect("a frame");
        }
        sock.send(own, "one more".into()).await.expect("sent");
        let frame = within(10, sock.recv()).await;
        let (_, frame) = frame.expect("there is no room again").expect("a frame");
        assert_eq!(frame, "one more");
    });
}

/// Waits until `node` keeps something for so `many` others alone.
async fn forgets_all_but(node: &RealSocket, many: usize) {
    let gone = async {
        while keeps(node) > many {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    within(10, gone).await.expect("a client is not forgotten");
}

#[test]
fn a_late_answer_to_a_client_that_is_gone_is_not_dialled() {
    traced(|env, lines| async move {
        let node = env.net().bind(at("127.0.0.1:0")).await.expect("a node");
        let client = env.net().bind(NO_ADDRESS).await.expect("a client");
        let to = node.local_addr();
        client.send(to, "ping".into()).await.expect("sent");
        let (gone, _) = node.recv().await.expect("a question");
        drop(client);
        forgets_all_but(&node, 0).await;
        node.send(gone, "late".into()).await.expect("sent");
        assert_eq!(keeps(&node), 0, "a client that is gone is dialled");
        let dropped = told(&lines, &["MessageDropped", "reason: Unreachable"]);
        assert_eq!(dropped, 1, "the trace says that it is lost");
    });
}

#[test]
fn clients_behind_one_address_do_not_get_what_is_for_another() {
    RealEnv::run(|env| async move {
        let node = env.net().bind(at("127.0.0.1:0")).await.expect("a node");
        let asks = async || {
            let client = env.net().bind(NO_ADDRESS).await.expect("a client");
            let to = node.local_addr();
            client.send(to, "ping".into()).await.expect("sent");
            let (name, _) = node.recv().await.expect("a question");
            (client, name)
        };
        let gets = async |client: &RealSocket| {
            let answer = within(10, client.recv()).await.expect("no answer");
            answer.expect("an answer").1
        };
        // Two at once. One goes, a third one comes, and then there is an answer to the first.
        let (first, to_first) = asks().await;
        let (second, to_second) = asks().await;
        let before = keeps(&node);
        drop(first);
        forgets_all_but(&node, before - 1).await;
        let (third, to_third) = asks().await;
        for (to, what) in [(to_first, "1"), (to_third, "3"), (to_second, "2")] {
            node.send(to, what.into()).await.expect("sent");
        }
        assert_eq!(gets(&third).await, "3", "the third gets what is for it");
        assert_eq!(gets(&second).await, "2", "the second gets what is for it");
    });
}

#[test]
fn what_still_waited_for_a_client_that_is_gone_is_traced() {
    traced(|env, lines| async move {
        let node = env.net().bind(at("127.0.0.1:0")).await.expect("a node");
        let (mut client, _) = dialled(node.local_addr(), "ananke-net 2 dials").await;
        let asks = write_frame(&mut client, MessageId::new(1), b"ping").await;
        asks.expect("sent");
        let (to, _) = node.recv().await.expect("a question");
        // It reads none of them, and the system takes some of them for it.
        for _ in 0..24 {
            node.send(to, vec![0; MIB].into()).await.expect("sent");
        }
        let mut waited = (usize::MAX, waits_for(&node, to) / MIB);
        while waited.0 != waited.1 {
            tokio::time::sleep(Duration::from_millis(500)).await;
            waited = (waited.1, waits_for(&node, to) / MIB);
        }
        assert!(waited.1 > 0, "the system has taken all of them");
        drop(client);
        forgets_all_but(&node, 0).await;
        let dropped = told(&lines, &["MessageDropped", "reason: Unreachable"]);
        assert_eq!(dropped, waited.1, "what waited for one that is gone");
    });
}

#[test]
fn a_connection_that_breaks_again_each_time_is_told_once() {
    traced(|env, lines| async move {
        let other = TcpListener::bind(at("127.0.0.1:0")).await.expect("bound");
        let to = other.local_addr().expect("an address");
        env.net().name(BTreeMap::from([(to, 2)]));
        let sock = env.net().bind(at("127.0.0.1:0")).await.expect("a socket");
        let sends = async {
            loop {
                sock.send(to, "one".into()).await.expect("sent");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        let breaks = async {
            for _ in 0..5 {
                let (mut stream, _) = other.accept().await.expect("a connection");
                read_frame(&mut stream).await.expect("the first words");
                stream.write_u32(HERE).await.expect("said");
                read_frame(&mut stream).await.expect("a frame");
                stream.shutdown().await.expect("shut down");
                // Until the socket has closed it too.
                while stream.read_u8().await.is_ok() {}
            }
        };
        tokio::select! {
            () = sends => {}
            broke = within(30, breaks) => broke.expect("it is not dialled again"),
        }
        let addr = format!("addr: {to}");
        let why = "the other side has closed the connection";
        let broken = told(&lines, &["PeerConnectionBroken", "node: 2", &addr, why]);
        assert_eq!(broken, 1, "lines of one that broke five times");
        assert_eq!(told(&lines, &["PeerUnreachable"]), 0, "each try got there");
    });
}

#[test]
fn what_the_log_has_told_it_tells_again_after_a_minute() {
    let from = Instant::now();
    let mut last = None;
    let says = [0, 1, 59, 60, 61, 119, 120].map(|second| {
        let now = from + Duration::from_secs(second);
        again(&mut last, now)
    });
    assert_eq!(says, [true, false, false, true, false, false, true]);
}

#[test]
fn no_frame_is_handed_to_a_connection_that_is_closed() {
    RealEnv::run(|_| async move {
        let other = TcpListener::bind(at("127.0.0.1:0")).await.expect("bound");
        let to = other.local_addr().expect("an address");
        let mut stream = TcpStream::connect(to).await.expect("a connection");
        let (mut far, _) = other.accept().await.expect("a connection");
        far.shutdown().await.expect("shut down");
        stream
            .readable()
            .await
            .expect("the system says that it is closed");
        let queue = SendQueue::default();
        queue.push(MessageId::new(1), "one".into());
        let (_, mut goes) = stream.split();
        let given = gives(&mut goes, &queue, &mut Instant::now()).await;
        assert!(given.is_err(), "a closed connection takes a frame");
        assert!(!queue.is_empty(), "the frame waits for the next one");
    });
}

/// Kills the process where the test fails.
struct Running(Child);

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Frames that one sends to the other while that one is stopped and after it, and the other at once when it goes on.
const COME: u32 = 1_000;
const HANDED_ON: u32 = 200;

fn number(frame: &Bytes) -> u32 {
    u32::from_be_bytes(frame[..].try_into().expect("a number"))
}

/// The process that is stopped. It says which of the frames have not come, and ends.
fn is_stopped() {
    on_one_thread(|env| async move {
        let sock = env.net().bind(at("127.0.0.1:0")).await.expect("a socket");
        println!("listens at={}", sock.local_addr());
        let (other, slow) = sock.recv().await.expect("the first frame");
        sock.send(other, Bytes::new()).await.expect("sent");
        let slow = at(std::str::from_utf8(&slow).expect("a text"));
        // Four bytes, which is what comes there first.
        sock.send(slow, "once".into()).await.expect("sent");
        let mut missing: BTreeSet<u32> = (0..COME).collect();
        let takes = async {
            while let Ok((_, frame)) = sock.recv().await {
                let number = number(&frame);
                assert!(missing.remove(&number), "{number} has come twice");
                if number == COME - 1 {
                    break;
                }
            }
        };
        let hands_on = async {
            let mut last = Instant::now();
            while last.elapsed() < SILENCE {
                last = Instant::now();
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            println!("was stopped for={:?}", last.elapsed());
            for number in 0..HANDED_ON {
                let frame = Bytes::copy_from_slice(&number.to_be_bytes());
                sock.send(other, frame).await.expect("sent");
            }
            std::future::pending::<()>().await;
        };
        let ends = async {
            tokio::select! {
                () = takes => {}
                () = hands_on => {}
            }
        };
        let ended = within(40, ends).await.is_some();
        println!("ended={ended}, missing={missing:?}");
    });
}

#[test]
fn one_that_was_stopped_for_seven_seconds_loses_nothing() {
    const IS_STOPPED: &str = "ANANKE_WIRES_IS_STOPPED";
    if std::env::var_os(IS_STOPPED).is_some() {
        return is_stopped();
    }
    // Only a whole process can be stopped, so this test starts itself again.
    let own = "real::net::wires::one_that_was_stopped_for_seven_seconds_loses_nothing";
    let child = Command::new(std::env::current_exe().expect("a path"))
        .args(["--exact", own, "--nocapture"])
        .env(IS_STOPPED, "")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .spawn();
    let mut child = Running(child.expect("started"));
    let mut lines = BufReader::new(child.0.stdout.take().expect("a pipe"));
    let mut line = String::new();
    while !line.contains("listens at=") {
        line.clear();
        let read = lines.read_line(&mut line).expect("a line");
        assert_ne!(read, 0, "the other process has ended");
    }
    let to = at(line.trim().split('=').next_back().expect("an address"));
    let stops = "sleep 1; kill -STOP $0; sleep 7; kill -CONT $0";
    let stops = Command::new("sh")
        .args(["-c", stops, &child.0.id().to_string()])
        .spawn();
    let mut stops = Running(stops.expect("a shell"));
    let mut not_handed_on: BTreeSet<u32> = (0..HANDED_ON).collect();
    let mut answered = None;
    let (process, left, answers) = (&mut child.0, &mut not_handed_on, &mut answered);
    RealEnv::run(|env| async move {
        let sock = env.net().bind(at("127.0.0.1:0")).await.expect("a socket");
        let slow = TcpListener::bind(at("127.0.0.1:0")).await.expect("bound");
        let sends = async {
            let first = slow.local_addr().expect("an address").to_string();
            sock.send(to, first.into()).await.expect("sent");
            for number in 0..COME {
                let frame = Bytes::copy_from_slice(&number.to_be_bytes());
                sock.send(to, frame).await.expect("sent");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            std::future::pending::<()>().await;
        };
        let takes = async {
            let _ = sock.recv().await.expect("the first frame");
            while let Ok((_, frame)) = sock.recv().await {
                left.remove(&number(&frame));
            }
        };
        // It dials here before it is stopped, and has its answer while it is.
        let answers_late = async {
            let (mut stream, _) = slow.accept().await.expect("a connection");
            read_frame(&mut stream).await.expect("the first words");
            tokio::time::sleep(Duration::from_secs(3)).await;
            stream.write_u32(HERE).await.expect("said");
            *answers = Some(stream.read_u32().await.map_err(|error| error.kind()));
            std::future::pending::<()>().await;
        };
        let ended = async {
            while process.try_wait().expect("a child").is_none() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        let all = async {
            tokio::select! {
                () = sends => {}
                () = takes => {}
                () = answers_late => {}
                () = ended => {}
            }
        };
        within(60, all)
            .await
            .expect("the other process does not end");
    });
    let _ = stops.0.wait();
    let mut said = String::new();
    lines.read_to_string(&mut said).expect("a text");
    // Its own lines alone: the others say once more that a test has passed.
    let own = |line: &&str| line.contains('=');
    let said = said.lines().filter(own).collect::<Vec<_>>().join("\n");
    eprintln!("{said}\nnot handed on={not_handed_on:?}, answered={answered:?}");
    assert!(said.contains("was stopped for="), "{said}");
    assert!(
        said.contains("ended=true, missing={}"),
        "what had come to one that was stopped is lost"
    );
    assert!(
        not_handed_on.is_empty(),
        "what it hands on when it goes on again is lost"
    );
    assert_eq!(answered, Some(Ok(4)), "a dial under way is given up");
}
