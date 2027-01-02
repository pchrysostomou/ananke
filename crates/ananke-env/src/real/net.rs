//! TCP transport for [`RealNet`] (DECISIONS.md D-015, D-328). No simulator sees this file, so it is kept small, and
//! what holds here stands at its top.
//!
//! - *Who dials.* A socket dials an address once it has a message for it, and sends what it has for that address on
//!   this connection. Two nodes have two connections, one that each has dialled.
//! - *What a socket sends to its own address* goes on no wire, since that address need not lead back to it. It goes to
//!   what has come, and is dropped if there is no room.
//! - *The first words* on a connection say who dials: a socket that is known by an address, or one that has none
//!   ([`NO_ADDRESS`]), as a client. The other side says at once that it is there. Nothing else is sent before.
//! - *An answer* to a socket with an address goes to that address. One without is named by its connection
//!   ([`name_of`]), and its answers go back on that. It is never dialled, and forgotten with the connection.
//! - *A frame* is a big-endian `u32` length, a big-endian `u64` message id, then the message, so the trace of the
//!   receiver names the same message as the sender's. It is sent once: one that was handed to a connection that then
//!   breaks is lost, and one that still waits goes out on the next connection (D-307).
//! - *Each side says that it is there* once it has sent nothing for [`BEAT`], and a side that has heard nothing for
//!   [`SILENCE`] gives the connection up. So a cut without a word costs seconds and not the kernel's minutes. What
//!   counts is any byte, so a long frame on a slow wire is no silence. Nor is a side that does not read: it says that
//!   it is there all the same.
//! - *A process that was stopped* looks at what has come meanwhile before it calls that time a silence, and looks
//!   whether the other side has closed a connection before it hands a frame to it ([`LOOK`]).
//! - *What waits* is bounded by its number and by its bytes, for each destination and at each socket. To go out, the
//!   oldest makes room. What has come waits at its connection, and the sender feels that.
//! - *Each task ends* with its socket.

use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::io;
use std::net::{IpAddr, SocketAddr, SocketAddrV6};
use std::pin::pin;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, Interest};
use tokio::net::tcp::WriteHalf;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc};
use tokio::time::{Instant, sleep, timeout};

use super::emit;
use super::watch::Runs;
use crate::{DropReason, MAX_FRAME_LEN, MessageId, NO_ADDRESS, Network, Socket, TraceEvent};

/// Frames queued per destination before the oldest is dropped.
pub const SEND_QUEUE_LEN: usize = 1024;
/// Their bytes: two of the longest frames, so that one always has room.
pub const SEND_QUEUE_BYTES: usize = 2 * MAX_FRAME_LEN;
/// Received messages buffered per socket before readers apply TCP backpressure.
const INBOUND_QUEUE_LEN: usize = 1024;
/// Their bytes. On top of them each connection holds the one frame that it reads.
const INBOUND_QUEUE_BYTES: usize = 2 * MAX_FRAME_LEN;
/// A side that has nothing to send says so often that it is there.
const BEAT: Duration = Duration::from_secs(1);
/// After so long without a byte a connection is given up, and a try to make one.
const SILENCE: Duration = Duration::from_secs(5);
/// So long a process that was stopped looks at what has come meanwhile. Its timers go off before it hears of that.
const LOOK: Duration = Duration::from_millis(100);
/// The log says once in this time at most that the connection to a node has broken.
const TOLD: Duration = Duration::from_secs(60);
const RECONNECT_MIN: Duration = Duration::from_millis(50);
const RECONNECT_MAX: Duration = Duration::from_secs(2);

/// What a connection begins with, in a frame of its own: this, and then who dials. A program of before D-328 said its
/// address alone, and ends a connection that begins otherwise.
const SPEAKS: &str = "ananke-net 2";
/// In the place of a frame's length: no frame, but I am here.
const HERE: u32 = u32::MAX;

/// Real sockets over TCP.
#[derive(Clone, Debug)]
pub struct RealNet {
    runs: Runs,
    /// Message ids, unique within this environment across every socket.
    next_message: Arc<AtomicU64>,
    nodes: Arc<OnceLock<BTreeMap<SocketAddr, u64>>>,
}

impl RealNet {
    pub(super) fn new(runs: Runs) -> Self {
        Self {
            runs,
            next_message: Arc::new(AtomicU64::new(0)),
            nodes: Arc::default(),
        }
    }

    /// Names the nodes of the cluster by their addresses. From now on the trace says of each of them when it
    /// cannot be reached ([`TraceEvent::PeerUnreachable`]). A client that is gone before its answer is none
    /// of them, and nothing is said. Only the first call counts.
    // D-299
    pub fn name(&self, nodes: BTreeMap<SocketAddr, u64>) {
        let _ = self.nodes.set(nodes);
    }

    /// A socket that listens on `listen`, and that the others know by the address `known`. The two differ where a
    /// router stands between, or where the socket listens on each address of the machine (`0.0.0.0`).
    ///
    /// # Errors
    ///
    /// The system's: it cannot listen there.
    // D-328
    pub async fn bind_known(
        &self,
        listen: SocketAddr,
        known: SocketAddr,
    ) -> io::Result<RealSocket> {
        let listener = TcpListener::bind(listen).await?;
        Ok(self.socket(Some(listener), known))
    }

    fn socket(&self, listener: Option<TcpListener>, known: SocketAddr) -> RealSocket {
        let (inbound, arrived) = mpsc::channel(INBOUND_QUEUE_LEN);
        let shared = Arc::new(Shared {
            known,
            inbound,
            room: Arc::new(Semaphore::new(INBOUND_QUEUE_BYTES)),
            peers: Mutex::default(),
            dialled_in: AtomicU32::new(0),
        });
        if let Some(listener) = listener {
            let accepts = accepts(shared.clone(), listener, self.runs.clone());
            self.runs.spawn(while_open(shared.clone(), accepts));
        }
        RealSocket {
            inner: Arc::new(SocketInner {
                runs: self.runs.clone(),
                next_message: self.next_message.clone(),
                nodes: self.nodes.clone(),
                inbound: tokio::sync::Mutex::new(arrived),
                shared,
            }),
        }
    }
}

impl Network for RealNet {
    type Socket = RealSocket;

    async fn bind(&self, addr: SocketAddr) -> io::Result<RealSocket> {
        if addr == NO_ADDRESS {
            return Ok(self.socket(None, addr));
        }
        let listener = TcpListener::bind(addr).await?;
        let known = listener.local_addr()?;
        Ok(self.socket(Some(listener), known))
    }
}

/// A bound TCP-backed socket. Dropping it closes the listener and stops every
/// connection task it owns.
#[derive(Clone, Debug)]
pub struct RealSocket {
    inner: Arc<SocketInner>,
}

/// A message that has arrived, from whom, and the room that it takes until somebody has it.
type Arrived = (SocketAddr, Bytes, OwnedSemaphorePermit);

struct SocketInner {
    runs: Runs,
    next_message: Arc<AtomicU64>,
    nodes: Arc<OnceLock<BTreeMap<SocketAddr, u64>>>,
    /// The tasks see by it that the socket is gone.
    inbound: tokio::sync::Mutex<mpsc::Receiver<Arrived>>,
    shared: Arc<Shared>,
}

/// What the tasks of a socket share with it.
struct Shared {
    /// The address that the others know it by, or [`NO_ADDRESS`].
    known: SocketAddr,
    inbound: mpsc::Sender<Arrived>,
    room: Arc<Semaphore>,
    /// What waits for each address that it has dialled, and for each name of one that has dialled in.
    peers: Mutex<BTreeMap<SocketAddr, Arc<SendQueue>>>,
    /// How many without an address have dialled in.
    dialled_in: AtomicU32,
}

impl std::fmt::Debug for SocketInner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SocketInner")
            .field("known", &self.shared.known)
            .finish_non_exhaustive()
    }
}

/// Runs `task` to its end, or until the socket is gone.
async fn while_open(shared: Arc<Shared>, task: impl Future<Output = ()>) {
    tokio::select! {
        () = shared.inbound.closed() => {}
        () = task => {}
    }
}

/// What this socket calls one that has no address, as long as its connection lasts: where that comes from, and the
/// number of the connection. Port 0 says that it cannot be dialled. A node's name has it too, but is an IPv4 address
/// (D-308).
fn name_of(from: IpAddr, number: u32) -> SocketAddr {
    let ip = match from {
        IpAddr::V4(ip) => ip.to_ipv6_mapped(),
        IpAddr::V6(ip) => ip,
    };
    SocketAddrV6::new(ip, 0, 0, number).into()
}

/// The bounded per-destination queue: drop-oldest on overflow (D-015).
#[derive(Default)]
struct SendQueue {
    frames: Mutex<Frames>,
    notify: Notify,
}

#[derive(Default)]
struct Frames {
    waiting: VecDeque<(MessageId, Bytes)>,
    bytes: usize,
}

impl Frames {
    fn pop(&mut self) -> Option<(MessageId, Bytes)> {
        let (id, frame) = self.waiting.pop_front()?;
        self.bytes -= frame.len();
        Some((id, frame))
    }
}

impl SendQueue {
    fn frames(&self) -> MutexGuard<'_, Frames> {
        self.frames.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Appends `frame`; returns the ids of the oldest ones that were dropped to make room.
    fn push(&self, id: MessageId, frame: Bytes) -> Vec<MessageId> {
        let mut frames = self.frames();
        let mut dropped = Vec::new();
        while frames.waiting.len() >= SEND_QUEUE_LEN
            || frames.bytes + frame.len() > SEND_QUEUE_BYTES
        {
            let Some((id, _)) = frames.pop() else { break };
            dropped.push(id);
        }
        frames.bytes += frame.len();
        frames.waiting.push_back((id, frame));
        drop(frames);
        self.notify.notify_one();
        dropped
    }

    fn is_empty(&self) -> bool {
        self.frames().waiting.is_empty()
    }

    /// Waits until there is a frame, and leaves it where it is.
    async fn filled(&self) {
        while self.is_empty() {
            self.notify.notified().await;
        }
    }
}

impl Socket for RealSocket {
    fn local_addr(&self) -> SocketAddr {
        self.inner.shared.known
    }

    fn send(&self, to: SocketAddr, msg: Bytes) -> impl Future<Output = io::Result<()>> + Send {
        std::future::ready(self.inner.enqueue(to, msg))
    }

    // `async fn` here still satisfies the trait's `impl Future + Send`; the compiler
    // checks the future is `Send`.
    async fn recv(&self) -> io::Result<(SocketAddr, Bytes)> {
        let mut inbound = self.inner.inbound.lock().await;
        let arrived = inbound.recv().await;
        let (from, msg, _room) =
            arrived.ok_or_else(|| io::Error::new(io::ErrorKind::BrokenPipe, "socket closed"))?;
        Ok((from, msg))
    }
}

impl SocketInner {
    fn enqueue(&self, to: SocketAddr, msg: Bytes) -> io::Result<()> {
        if msg.len() > MAX_FRAME_LEN {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "message exceeds MAX_FRAME_LEN",
            ));
        }
        let id = MessageId::new(self.next_message.fetch_add(1, Ordering::Relaxed));
        emit(TraceEvent::MessageSent {
            id,
            from: self.shared.known,
            to,
            payload: msg.clone().into(),
        });
        if to == self.shared.known && to != NO_ADDRESS {
            self.shared.comes_from_itself(id, msg);
            return Ok(());
        }
        let mut peers = self.shared.peers();
        let (dropped, reason) = match peers.get(&to) {
            Some(queue) => (queue.push(id, msg), DropReason::QueueFull),
            // It had no address, and its connection is gone.
            None if to.is_ipv6() && to.port() == 0 => (vec![id], DropReason::Unreachable),
            None => {
                let queue = Arc::new(SendQueue::default());
                queue.push(id, msg);
                peers.insert(to, queue.clone());
                let node = self.nodes.get().and_then(|nodes| nodes.get(&to)).copied();
                let dials = dials(self.shared.clone(), to, node, queue);
                self.runs.spawn(while_open(self.shared.clone(), dials));
                (Vec::new(), DropReason::QueueFull)
            }
        };
        drop(peers);
        self.shared.dropped(to, &dropped, reason);
        Ok(())
    }
}

/// Drains one destination's queue over a connection that is made when there is something to send, and made again
/// whenever it has ended.
///
/// If the peer is a `node` of the cluster, the first try that fails is traced and the ones after it are not,
/// until there is a connection again. That a connection has broken is traced once a minute at most.
async fn dials(shared: Arc<Shared>, to: SocketAddr, node: Option<u64>, queue: Arc<SendQueue>) {
    let mut backoff = RECONNECT_MIN;
    let mut lost = false;
    let mut told = None;
    loop {
        queue.filled().await;
        match heard(dial(to, shared.known)).await {
            Ok(stream) => {
                backoff = RECONNECT_MIN;
                if let Some(node) = node.filter(|_| lost) {
                    emit(TraceEvent::PeerReached { node, addr: to });
                }
                lost = false;
                let error = shared.carries(stream, to, &queue).await;
                if let Some(node) = node.filter(|_| again(&mut told, Instant::now())) {
                    let (addr, error) = (to, error.to_string());
                    emit(TraceEvent::PeerConnectionBroken { node, addr, error });
                }
            }
            Err(error) => {
                if let Some(node) = node.filter(|_| !lost) {
                    let (addr, error) = (to, error.to_string());
                    emit(TraceEvent::PeerUnreachable { node, addr, error });
                }
                lost = true;
                sleep(backoff).await;
                backoff = (backoff * 2).min(RECONNECT_MAX);
            }
        }
    }
}

/// Whether the log says now what it has `told` before: once in [`TOLD`] at most.
fn again(told: &mut Option<Instant>, now: Instant) -> bool {
    let says = told.is_none_or(|told| now - told >= TOLD);
    if says {
        *told = Some(now);
    }
    says
}

/// A connection to `to`, once somebody there has said that he understands who dials: the socket `known`.
async fn dial(to: SocketAddr, known: SocketAddr) -> io::Result<TcpStream> {
    let mut stream = TcpStream::connect(to).await?;
    stream.set_nodelay(true)?;
    let hello = match known == NO_ADDRESS {
        true => format!("{SPEAKS} dials"),
        false => format!("{SPEAKS} at {known}"),
    };
    write_frame(&mut stream, MessageId::new(0), hello.as_bytes()).await?;
    match stream.read_u32().await {
        Ok(HERE) => Ok(stream),
        Err(error) if error.kind() != io::ErrorKind::UnexpectedEof => Err(error),
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "what answers there is no node of this version of the program",
        )),
    }
}

/// What `comes` within [`SILENCE`]. A process that was stopped finds that this time is over before it hears of what
/// has come meanwhile, so it looks once more before it calls that a silence.
async fn heard<T>(comes: impl Future<Output = io::Result<T>>) -> io::Result<T> {
    let mut comes = pin!(comes);
    if let Ok(came) = timeout(SILENCE, &mut comes).await {
        return came;
    }
    timeout(LOOK, comes).await.unwrap_or_else(|_| Err(silent()))
}

fn silent() -> io::Error {
    let what = format!("no answer for {} seconds", SILENCE.as_secs());
    io::Error::new(io::ErrorKind::TimedOut, what)
}

/// Accepts inbound connections and starts a task for each.
async fn accepts(shared: Arc<Shared>, listener: TcpListener, runs: Runs) {
    loop {
        match listener.accept().await {
            Ok((stream, from)) => {
                let answers = answers(shared.clone(), stream, from.ip());
                runs.spawn(while_open(shared.clone(), answers));
            }
            // Transient failures such as running out of descriptors: back off briefly.
            Err(_) => sleep(Duration::from_millis(10)).await,
        }
    }
}

/// A connection that somebody at `ip` has dialled, from its first words to its end.
async fn answers(shared: Arc<Shared>, mut stream: TcpStream, ip: IpAddr) {
    let Ok((_, hello)) = read_frame(&mut stream).await else {
        return;
    };
    let hello = std::str::from_utf8(&hello).ok();
    let Some(who) = hello.and_then(|hello| hello.strip_prefix(SPEAKS)) else {
        return;
    };
    let only_dials = who == " dials";
    let from = match who.strip_prefix(" at ").map(str::parse) {
        _ if only_dials => name_of(ip, shared.dialled_in.fetch_add(1, Ordering::Relaxed)),
        Some(Ok(at)) => at,
        _ => return,
    };
    if stream.set_nodelay(true).is_err() || stream.write_u32(HERE).await.is_err() {
        return;
    }
    if only_dials {
        let queue = shared.learns(from);
        shared.carries(stream, from, &queue).await;
        shared.forgets(from);
    } else {
        // What this side has for that address goes on the connection that it dials itself.
        shared.carries(stream, from, &SendQueue::default()).await;
    }
}

impl Shared {
    fn peers(&self) -> MutexGuard<'_, BTreeMap<SocketAddr, Arc<SendQueue>>> {
        self.peers.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// From now on there is a connection to `name`, which takes what comes into this queue.
    fn learns(&self, name: SocketAddr) -> Arc<SendQueue> {
        let queue = Arc::new(SendQueue::default());
        self.peers().insert(name, queue.clone());
        queue
    }

    /// The connection of `name` is gone, and with it what still waited for that one.
    fn forgets(&self, name: SocketAddr) {
        let queue = self.peers().remove(&name);
        let mut waited = Vec::new();
        while let Some((id, _)) = queue.as_ref().and_then(|queue| queue.frames().pop()) {
            waited.push(id);
        }
        self.dropped(name, &waited, DropReason::Unreachable);
    }

    fn dropped(&self, to: SocketAddr, ids: &[MessageId], reason: DropReason) {
        for id in ids {
            emit(TraceEvent::MessageDropped {
                id: *id,
                from: self.known,
                to,
                reason,
            });
        }
    }

    /// Writes what `queue` has and takes what comes from `from`, until the other side is gone or silent. Gives which.
    async fn carries(
        &self,
        mut stream: TcpStream,
        from: SocketAddr,
        queue: &SendQueue,
    ) -> io::Error {
        let (mut comes, mut goes) = stream.split();
        let takes = async {
            loop {
                if let Err(ended) = self.takes(&mut comes, from).await {
                    return ended;
                }
            }
        };
        let gives = async {
            let mut said = Instant::now();
            while gives(&mut goes, queue, &mut said).await.is_ok() {}
            // The other side is gone. What it has sent before can still be read, and then that ends too.
            std::future::pending().await
        };
        tokio::select! {
            ended = takes => ended,
            ended = gives => ended,
        }
    }

    /// A frame that the socket has sent to its own address. Nobody can wait here until there is room for it.
    fn comes_from_itself(&self, id: MessageId, frame: Bytes) {
        let len = frame.len();
        let bytes = u32::try_from(len).expect("no frame is longer than MAX_FRAME_LEN");
        let room = self.room.clone().try_acquire_many_owned(bytes).ok();
        let has_it = room.and_then(|room| self.inbound.try_send((self.known, frame, room)).ok());
        match has_it {
            Some(()) => self.delivered(id, self.known, len),
            None => self.dropped(self.known, &[id], DropReason::QueueFull),
        }
    }

    fn delivered(&self, id: MessageId, from: SocketAddr, len: usize) {
        emit(TraceEvent::MessageDelivered {
            dup: false,
            id,
            from,
            to: self.known,
            len,
        });
    }

    /// Takes the next frame, once there is room for it.
    async fn takes(
        &self,
        comes: &mut (impl AsyncRead + Unpin),
        from: SocketAddr,
    ) -> io::Result<()> {
        let (id, frame) = read_frame(comes).await?;
        let len = frame.len();
        let closed = || io::Error::from(io::ErrorKind::BrokenPipe);
        let bytes = u32::try_from(len).expect("no frame is longer than MAX_FRAME_LEN");
        let room = self.room.clone().acquire_many_owned(bytes).await;
        let arrived = (from, frame, room.map_err(|_| closed())?);
        self.inbound.send(arrived).await.map_err(|_| closed())?;
        self.delivered(id, from, len);
        Ok(())
    }
}

/// Writes the next frame, or that this side is there if none comes. `said` is when it has written the last time.
async fn gives(goes: &mut WriteHalf<'_>, queue: &SendQueue, said: &mut Instant) -> io::Result<()> {
    let _ = timeout(BEAT, queue.filled()).await;
    // The other side has heard nothing for as long, and may have closed. This process was stopped, and has not heard.
    if said.elapsed() >= SILENCE {
        sleep(LOOK).await;
    }
    // What is handed to a closed connection is lost, and what stays in the queue goes out on the next one.
    let either = Interest::READABLE | Interest::WRITABLE;
    if goes.ready(either).await?.is_read_closed() {
        return Err(io::ErrorKind::BrokenPipe.into());
    }
    let next = queue.frames().pop();
    match next {
        // A failed write loses this frame; nothing is retried (D-015).
        Some((id, frame)) => write_frame(goes, id, &frame).await?,
        None => goes.write_u32(HERE).await?,
    }
    *said = Instant::now();
    Ok(())
}

/// The next frame, past each word that the other side is there.
async fn read_frame(comes: &mut (impl AsyncRead + Unpin)) -> io::Result<(MessageId, Bytes)> {
    let mut len = HERE.to_be_bytes();
    while u32::from_be_bytes(len) == HERE {
        fill(comes, &mut len).await?;
    }
    let len = u32::from_be_bytes(len) as usize;
    if len > MAX_FRAME_LEN {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "frame exceeds MAX_FRAME_LEN",
        ));
    }
    let mut id = [0; 8];
    fill(comes, &mut id).await?;
    let mut buf = vec![0u8; len];
    fill(comes, &mut buf).await?;
    Ok((MessageId::new(u64::from_be_bytes(id)), Bytes::from(buf)))
}

/// Fills `buf`. That may take as long as it needs, but no part of it longer than [`SILENCE`].
async fn fill(comes: &mut (impl AsyncRead + Unpin), buf: &mut [u8]) -> io::Result<()> {
    let mut filled = 0;
    while filled < buf.len() {
        match heard(comes.read(&mut buf[filled..])).await? {
            0 => {
                let what = "the other side has closed the connection";
                return Err(io::Error::new(io::ErrorKind::UnexpectedEof, what));
            }
            read => filled += read,
        }
    }
    Ok(())
}

async fn write_frame(
    goes: &mut (impl AsyncWrite + Unpin),
    id: MessageId,
    frame: &[u8],
) -> io::Result<()> {
    let len = u32::try_from(frame.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "frame too long"))?;
    goes.write_u32(len).await?;
    goes.write_u64(id.get()).await?;
    goes.write_all(frame).await
}

#[cfg(any(test, feature = "wire"))]
mod wire;
#[cfg(test)]
mod wires;

#[cfg(any(test, feature = "wire"))]
pub use self::wire::Wire;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Environment, RealEnv};

    /// Hears who dials, and says that somebody is there.
    async fn greeted(stream: &mut TcpStream) {
        read_frame(stream).await.expect("the hello");
        stream.write_u32(HERE).await.expect("said");
    }

    #[test]
    fn a_connection_that_the_other_side_has_closed_is_closed_here_too() {
        RealEnv::run(|env| async move {
            let any: SocketAddr = "127.0.0.1:0".parse().expect("an address");
            let other = TcpListener::bind(any).await.expect("a listener");
            let to = other.local_addr().expect("an address");
            let sock = env.net().bind(any).await.expect("a socket");
            for sent in ["one", "two"] {
                sock.send(to, sent.into()).await.expect("sent");
                let (mut stream, _) = other.accept().await.expect("a connection");
                greeted(&mut stream).await;
                let (_, frame) = read_frame(&mut stream).await.expect("a frame");
                assert_eq!(frame, sent);
                // This side says that it is done. A read ends once the socket has closed the other one.
                stream.shutdown().await.expect("shut down");
                let end = tokio::time::timeout(Duration::from_secs(10), stream.read_u8()).await;
                assert!(end.expect("still open after ten seconds").is_err());
            }
        });
    }

    #[test]
    fn a_frame_whose_write_fails_is_not_sent_again() {
        RealEnv::run(|env| async move {
            let any: SocketAddr = "127.0.0.1:0".parse().expect("an address");
            let other = TcpListener::bind(any).await.expect("a listener");
            let to = other.local_addr().expect("an address");
            let sock = env.net().bind(any).await.expect("a socket");
            // More than the two sides of a connection hold, so the write is under way when it breaks.
            let long = vec![0_u8; MAX_FRAME_LEN];
            sock.send(to, long.into()).await.expect("sent");
            let (mut stream, _) = other.accept().await.expect("a connection");
            greeted(&mut stream).await;
            let begun = stream.read_u32().await.expect("a length");
            assert_eq!(begun as usize, MAX_FRAME_LEN);
            drop(stream);
            sock.send(to, "two".into()).await.expect("sent");
            let next = tokio::time::timeout(Duration::from_secs(10), other.accept()).await;
            let (mut stream, _) = next.expect("none in ten seconds").expect("a connection");
            greeted(&mut stream).await;
            let (_, frame) = read_frame(&mut stream).await.expect("a frame");
            assert!(
                frame == "two",
                "a frame of {} bytes came first",
                frame.len()
            );
        });
    }
}
