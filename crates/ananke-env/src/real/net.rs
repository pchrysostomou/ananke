//! TCP transport for [`RealNet`] (DECISIONS.md D-015).
//!
//! One outbound TCP connection per destination, created lazily by a background task
//! owned by the socket. The first frame on a connection is a hello carrying the
//! sender's bound address; every frame is a big-endian `u32` payload length, a
//! big-endian `u64` message id, then the payload, so the receiver's trace names the
//! same message the sender's does. Nothing is retransmitted: a frame handed to a
//! connection that then breaks is lost. This path is invisible to the simulator, so it
//! is kept deliberately small.

use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, mpsc};
use tokio::task::JoinHandle;

use super::emit;
use super::watch::Runs;
use crate::{DropReason, MAX_FRAME_LEN, MessageId, Network, Socket, TraceEvent};

/// Frames queued per destination before the oldest is dropped.
pub const SEND_QUEUE_LEN: usize = 1024;
/// Received messages buffered per socket before readers apply TCP backpressure.
const INBOUND_QUEUE_LEN: usize = 1024;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const RECONNECT_MIN: Duration = Duration::from_millis(50);
const RECONNECT_MAX: Duration = Duration::from_secs(2);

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
}

impl Network for RealNet {
    type Socket = RealSocket;

    fn bind(&self, addr: SocketAddr) -> impl Future<Output = io::Result<RealSocket>> + Send {
        let runs = self.runs.clone();
        let next_message = self.next_message.clone();
        let nodes = self.nodes.clone();
        async move {
            let listener = TcpListener::bind(addr).await?;
            let local = listener.local_addr()?;
            let (inbound_tx, inbound_rx) = mpsc::channel(INBOUND_QUEUE_LEN);
            let accept = runs.spawn(accept_loop(listener, local, inbound_tx, runs.clone()));
            Ok(RealSocket {
                inner: Arc::new(SocketInner {
                    runs,
                    local,
                    next_message,
                    nodes,
                    inbound: tokio::sync::Mutex::new(inbound_rx),
                    peers: Mutex::new(BTreeMap::new()),
                    accept,
                }),
            })
        }
    }
}

/// A bound TCP-backed socket. Dropping it closes the listener and stops every
/// connection task it owns.
#[derive(Clone, Debug)]
pub struct RealSocket {
    inner: Arc<SocketInner>,
}

struct SocketInner {
    runs: Runs,
    local: SocketAddr,
    next_message: Arc<AtomicU64>,
    nodes: Arc<OnceLock<BTreeMap<SocketAddr, u64>>>,
    inbound: tokio::sync::Mutex<mpsc::Receiver<(SocketAddr, Bytes)>>,
    peers: Mutex<BTreeMap<SocketAddr, Peer>>,
    accept: JoinHandle<()>,
}

impl std::fmt::Debug for SocketInner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SocketInner")
            .field("local", &self.local)
            .finish_non_exhaustive()
    }
}

impl Drop for SocketInner {
    fn drop(&mut self) {
        self.accept.abort();
        for peer in self
            .peers
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
        {
            peer.task.abort();
        }
    }
}

struct Peer {
    queue: Arc<SendQueue>,
    task: JoinHandle<()>,
}

/// The bounded per-destination queue: drop-oldest on overflow (D-015).
#[derive(Default)]
struct SendQueue {
    frames: Mutex<VecDeque<(MessageId, Bytes)>>,
    notify: Notify,
}

impl SendQueue {
    /// Appends `frame`; returns the id of the oldest frame if it was dropped to make room.
    fn push(&self, id: MessageId, frame: Bytes) -> Option<MessageId> {
        let mut frames = self.frames.lock().unwrap_or_else(PoisonError::into_inner);
        let dropped = if frames.len() >= SEND_QUEUE_LEN {
            frames.pop_front().map(|(id, _)| id)
        } else {
            None
        };
        frames.push_back((id, frame));
        drop(frames);
        self.notify.notify_one();
        dropped
    }

    async fn pop(&self) -> (MessageId, Bytes) {
        loop {
            let next = self
                .frames
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .pop_front();
            match next {
                Some(frame) => return frame,
                None => self.notify.notified().await,
            }
        }
    }

    /// Waits until there is a frame, and leaves it where it is.
    async fn filled(&self) {
        let empty = || {
            let frames = self.frames.lock();
            frames.unwrap_or_else(PoisonError::into_inner).is_empty()
        };
        while empty() {
            self.notify.notified().await;
        }
    }
}

impl Socket for RealSocket {
    fn local_addr(&self) -> SocketAddr {
        self.inner.local
    }

    fn send(&self, to: SocketAddr, msg: Bytes) -> impl Future<Output = io::Result<()>> + Send {
        std::future::ready(self.inner.enqueue(to, msg))
    }

    // `async fn` here still satisfies the trait's `impl Future + Send`; the compiler
    // checks the future is `Send`.
    async fn recv(&self) -> io::Result<(SocketAddr, Bytes)> {
        let mut inbound = self.inner.inbound.lock().await;
        inbound
            .recv()
            .await
            .ok_or_else(|| io::Error::new(io::ErrorKind::BrokenPipe, "socket closed"))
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
        let queue = {
            let mut peers = self.peers.lock().unwrap_or_else(PoisonError::into_inner);
            let peer = peers.entry(to).or_insert_with(|| {
                let queue = Arc::new(SendQueue::default());
                let node = self.nodes.get().and_then(|nodes| nodes.get(&to)).copied();
                let task = peer_loop(self.local, to, node, queue.clone());
                let task = self.runs.spawn(task);
                Peer { queue, task }
            });
            peer.queue.clone()
        };
        emit(TraceEvent::MessageSent {
            id,
            from: self.local,
            to,
            payload: msg.clone().into(),
        });
        if let Some(dropped) = queue.push(id, msg) {
            emit(TraceEvent::MessageDropped {
                id: dropped,
                from: self.local,
                to,
                reason: DropReason::QueueFull,
            });
        }
        Ok(())
    }
}

/// Drains one destination's queue over a connection that is rebuilt whenever it breaks.
///
/// A connection that the other side has closed is closed here too, and there is another one when there is
/// something to send. A node answers each client at an address of its own, so without this it would keep one
/// open file for every client that ever asked it something, until it has no more files (D-302).
///
/// If the peer is a `node` of the cluster, the first try that fails is traced and the ones after it are not,
/// until there is a connection again.
async fn peer_loop(local: SocketAddr, peer: SocketAddr, node: Option<u64>, queue: Arc<SendQueue>) {
    let mut backoff = RECONNECT_MIN;
    let mut lost = false;
    loop {
        queue.filled().await;
        let mut stream = match connect(peer, local).await {
            Ok(stream) => stream,
            Err(error) => {
                if let Some(node) = node.filter(|_| !lost) {
                    let (addr, error) = (peer, error.to_string());
                    emit(TraceEvent::PeerUnreachable { node, addr, error });
                }
                lost = true;
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(RECONNECT_MAX);
                continue;
            }
        };
        backoff = RECONNECT_MIN;
        if let Some(node) = node.filter(|_| lost) {
            emit(TraceEvent::PeerReached { node, addr: peer });
        }
        lost = false;
        loop {
            let (id, frame) = tokio::select! {
                frame = queue.pop() => frame,
                // Nothing comes on this connection, so a read ends only once the other side is gone.
                _ = stream.read_u8() => break,
            };
            // A failed write loses this frame; nothing is retried (D-015).
            if write_frame(&mut stream, id, &frame).await.is_err() {
                break;
            }
        }
    }
}

async fn connect(peer: SocketAddr, local: SocketAddr) -> io::Result<TcpStream> {
    let mut stream = tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(peer))
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "connect timed out"))??;
    stream.set_nodelay(true)?;
    write_frame(&mut stream, MessageId::new(0), local.to_string().as_bytes()).await?;
    Ok(stream)
}

/// Accepts inbound connections and starts a reader for each. Readers stop on their own
/// when the socket is dropped, because the inbound receiver goes away.
async fn accept_loop(
    listener: TcpListener,
    local: SocketAddr,
    inbound: mpsc::Sender<(SocketAddr, Bytes)>,
    runs: Runs,
) {
    loop {
        match listener.accept().await {
            Ok((stream, _)) => {
                runs.spawn(reader_loop(stream, local, inbound.clone()));
            }
            // Transient failures such as running out of descriptors: back off briefly.
            Err(_) => tokio::time::sleep(Duration::from_millis(10)).await,
        }
    }
}

async fn reader_loop(
    mut stream: TcpStream,
    local: SocketAddr,
    inbound: mpsc::Sender<(SocketAddr, Bytes)>,
) {
    let hello = tokio::select! {
        frame = read_frame(&mut stream) => frame,
        () = inbound.closed() => return,
    };
    let from = hello
        .ok()
        .and_then(|(_, h)| std::str::from_utf8(&h).ok()?.parse::<SocketAddr>().ok());
    let Some(from) = from else { return };
    loop {
        let (id, frame) = tokio::select! {
            frame = read_frame(&mut stream) => match frame {
                Ok(frame) => frame,
                Err(_) => return,
            },
            () = inbound.closed() => return,
        };
        let len = frame.len();
        if inbound.send((from, frame)).await.is_err() {
            return;
        }
        emit(TraceEvent::MessageDelivered {
            dup: false,
            id,
            from,
            to: local,
            len,
        });
    }
}

async fn read_frame(stream: &mut TcpStream) -> io::Result<(MessageId, Bytes)> {
    let len = stream.read_u32().await? as usize;
    if len > MAX_FRAME_LEN {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "frame exceeds MAX_FRAME_LEN",
        ));
    }
    let id = MessageId::new(stream.read_u64().await?);
    let mut buf = vec![0u8; len];
    stream.read_exact(&mut buf).await?;
    Ok((id, Bytes::from(buf)))
}

async fn write_frame(stream: &mut TcpStream, id: MessageId, frame: &[u8]) -> io::Result<()> {
    let len = u32::try_from(frame.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "frame too long"))?;
    stream.write_u32(len).await?;
    stream.write_u64(id.get()).await?;
    stream.write_all(frame).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Environment, RealEnv};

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
                read_frame(&mut stream).await.expect("the hello");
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
            read_frame(&mut stream).await.expect("the hello");
            let begun = stream.read_u32().await.expect("a length");
            assert_eq!(begun as usize, MAX_FRAME_LEN);
            drop(stream);
            sock.send(to, "two".into()).await.expect("sent");
            let next = tokio::time::timeout(Duration::from_secs(10), other.accept()).await;
            let (mut stream, _) = next.expect("none in ten seconds").expect("a connection");
            read_frame(&mut stream).await.expect("the hello");
            let (_, frame) = read_frame(&mut stream).await.expect("a frame");
            assert!(
                frame == "two",
                "a frame of {} bytes came first",
                frame.len()
            );
        });
    }
}
