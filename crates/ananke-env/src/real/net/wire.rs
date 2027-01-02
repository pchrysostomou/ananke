//! A wire between two machines for the tests, which have one machine alone. The tests of other crates have it with the
//! feature `wire` (D-328).

use std::sync::atomic::AtomicBool;

use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::oneshot;

use super::*;

/// What gets through of a connection that begins with these words.
type Lets = dyn Fn(&str) -> Option<String> + Send + Sync;

/// A wire between the sockets that dial `at` and the one at its other end, as a router makes it. It runs on a thread of
/// its own until it is dropped.
#[derive(Debug)]
pub struct Wire {
    /// Where it is dialled.
    pub at: SocketAddr,
    _open: oneshot::Sender<()>,
}

impl Wire {
    /// A wire that is dialled at `at` and leads to the socket that listens at `to`.
    ///
    /// Who dials says in the first words of a connection who it is. `lets` is asked about them for each part that
    /// comes, and gives the words that go on in their place, or `None` while nothing gets through. A part that does
    /// not get through is lost without a word to either side, and its connection passes nothing any more: that router
    /// has forgotten it.
    ///
    /// # Errors
    ///
    /// The system's: nobody can listen at `at`, or it gives no thread.
    pub fn new(
        at: SocketAddr,
        to: SocketAddr,
        lets: impl Fn(&str) -> Option<String> + Send + Sync + 'static,
    ) -> io::Result<Self> {
        let listener = std::net::TcpListener::bind(at)?;
        listener.set_nonblocking(true)?;
        let at = listener.local_addr()?;
        let (open, closed) = oneshot::channel();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let runs = async move {
            tokio::select! {
                _ = closed => {}
                ended = takes(listener, to, Arc::new(lets)) => eprintln!("the wire at {at}: {ended:?}"),
            }
        };
        std::thread::Builder::new().spawn(move || runtime.block_on(runs))?;
        Ok(Self { at, _open: open })
    }
}

async fn takes(listener: std::net::TcpListener, to: SocketAddr, lets: Arc<Lets>) -> io::Result<()> {
    let listener = TcpListener::from_std(listener)?;
    loop {
        let (near, _) = listener.accept().await?;
        tokio::spawn(carries(near, to, lets.clone()));
    }
}

/// One connection. It ends where the other end cannot be reached.
async fn carries(mut near: TcpStream, to: SocketAddr, lets: Arc<Lets>) -> io::Result<()> {
    let mut far = TcpStream::connect(to).await?;
    near.set_nodelay(true)?;
    far.set_nodelay(true)?;
    let (id, hello) = read_frame(&mut near).await?;
    let hello = String::from_utf8_lossy(&hello).into_owned();
    let goes_on = lets(&hello);
    let forgotten = AtomicBool::new(goes_on.is_none());
    if let Some(words) = goes_on {
        write_frame(&mut far, id, words.as_bytes()).await?;
    }
    let gets_through = || {
        if lets(&hello).is_none() {
            forgotten.store(true, Ordering::SeqCst);
        }
        !forgotten.load(Ordering::SeqCst)
    };
    let (near_in, near_out) = near.into_split();
    let (far_in, far_out) = far.into_split();
    tokio::join!(
        passes(near_in, far_out, gets_through),
        passes(far_in, near_out, gets_through)
    );
    Ok(())
}

async fn passes(mut from: OwnedReadHalf, mut to: OwnedWriteHalf, gets_through: impl Fn() -> bool) {
    let mut part = vec![0; 1 << 16];
    while let Ok(len @ 1..) = from.read(&mut part).await {
        if gets_through() && to.write_all(&part[..len]).await.is_err() {
            return;
        }
    }
    if !gets_through() {
        // Nor does it pass on that one side has closed.
        std::future::pending::<()>().await;
    }
}
