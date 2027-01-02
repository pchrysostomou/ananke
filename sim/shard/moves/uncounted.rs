//! An operator's connection, and how it added a node before D-277.
//!
//! A move can bring a node that is not in the register, and the operator adds it first (SHARD.md §2, Q8). Since
//! D-277 its driver reads the node's record before that, and the command names the count that it replaces. One
//! more read and eight more bytes move every run that has such a move. A pin whose seed was found before then
//! has the run that it was found on where the schedule says [`Schedule::registers_uncounted`].
//!
//! The simulator draws for each step that a task makes, and an answer that comes late makes the driver take
//! one. So the old command goes out from the driver's own socket, and [`Own`] is there to share it.
// D-277

use std::future::Future;
use std::ops::{Deref, DerefMut};

use ananke_env::{Decision, TaskHandle};

use super::*;

/// The client ids of the old commands, one for each drawn move, so that the driver takes no late answer
/// to one of them for its own.
const UNCOUNTED: u64 = 93 << 32;

/// The driver of a drawn move's operator. It adds a node by its schedule's word, and is the product's
/// [`MoveDriver`] in all else.
pub(super) struct Connection<E: Environment> {
    driver: MoveDriver<Own<E>>,
    env: Own<E>,
    /// The client that adds a node as before D-277, if the schedule has it so.
    uncounted: Option<u64>,
}

impl<E: Environment> Connection<E> {
    /// The connection of drawn move `i`'s operator.
    pub(super) async fn open(
        env: &E,
        i: u64,
        variants: RangeVariants,
        uncounted: bool,
    ) -> io::Result<Self> {
        let at = admin_addr(MOVE_ADMIN + i);
        let env = Own {
            net: Shared(Arc::new(env.net().bind(at).await?)),
            env: env.clone(),
        };
        let roots = (1..=BOOTSTRAP)
            .map(|id| (ServerId(id), server_addr(id)))
            .collect();
        let driver = MoveDriver::bind(env.clone(), at, OPERATOR | (i + 1), roots, ANSWER).await?;
        Ok(Self {
            driver: driver.with_variants(variants),
            env,
            uncounted: uncounted.then_some(UNCOUNTED | (i + 1)),
        })
    }

    /// Adds `to` to the register, and says whether range 0 answered with its record.
    pub(super) async fn register_node(
        &mut self,
        to: ServerId,
        address: SocketAddr,
    ) -> io::Result<bool> {
        let Some(client) = self.uncounted else {
            return self.driver.register_node(to, address).await;
        };
        let address = Bytes::from(address.to_string());
        let clock = self.env.clock();
        let deadline = clock.now() + ANSWER;
        let seq = clock.now().as_nanos();
        let request = RangedRequest {
            range: RangeId(ROOT_RANGE),
            generation: FIRST_GENERATION,
            request: Request {
                client,
                seq,
                command: Command::AddNode {
                    node: to.0,
                    address: address.clone(),
                    replaces: None,
                    store: None,
                },
            },
        }
        .encode();
        for root in 1..=BOOTSTRAP {
            self.env
                .net
                .send(server_addr(root), request.clone())
                .await?;
        }
        while clock.now() < deadline {
            let recv = pin!(self.env.net.recv());
            let timer = pin!(clock.sleep_until(deadline));
            let Either::Left(came) = race(&self.env, recv, timer).await else {
                break;
            };
            if let Ok(answer) = RangedResponse::decode(came?.1)
                && (answer.response.client, answer.response.seq) == (client, seq)
                && let Reply::Outcome(Outcome::Value(record)) = answer.response.reply
            {
                // The record of a node that was added once is its address and no more.
                return Ok(record == Some(address));
            }
        }
        Ok(false)
    }
}

impl<E: Environment> Deref for Connection<E> {
    type Target = MoveDriver<Own<E>>;

    fn deref(&self) -> &Self::Target {
        &self.driver
    }
}

impl<E: Environment> DerefMut for Connection<E> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.driver
    }
}

/// The driver's environment: `env`, whose net hands out the one socket that was bound for the driver.
pub(super) struct Own<E: Environment> {
    env: E,
    net: Shared<<E::Net as Network>::Socket>,
}

impl<E: Environment> Clone for Own<E> {
    fn clone(&self) -> Self {
        Self {
            env: self.env.clone(),
            net: self.net.clone(),
        }
    }
}

impl<E: Environment> Environment for Own<E> {
    type Clock = E::Clock;
    type Fs = E::Fs;
    type Net = Shared<<E::Net as Network>::Socket>;
    type Rng = E::Rng;

    fn clock(&self) -> &Self::Clock {
        self.env.clock()
    }

    fn fs(&self) -> &Self::Fs {
        self.env.fs()
    }

    fn net(&self) -> &Self::Net {
        &self.net
    }

    fn rng(&self) -> &Self::Rng {
        self.env.rng()
    }

    fn sched_rng(&self) -> &Self::Rng {
        self.env.sched_rng()
    }

    fn range_rng(&self, range: u64) -> Self::Rng {
        self.env.range_rng(range)
    }

    fn spawn<F: Future<Output = ()> + Send + 'static>(
        &self,
        name: &'static str,
        f: F,
    ) -> TaskHandle {
        self.env.spawn(name, f)
    }

    fn trace(&self, event: TraceEvent) {
        self.env.trace(event);
    }

    fn decision(&self) -> Decision {
        self.env.decision()
    }

    fn trace_decided(&self, decided: Decision, event: TraceEvent) {
        self.env.trace_decided(decided, event);
    }
}

/// A bound socket that two hold, as the net that hands it out.
pub(super) struct Shared<S>(Arc<S>);

impl<S> Clone for Shared<S> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<S: Socket> Network for Shared<S> {
    type Socket = Self;

    async fn bind(&self, _: SocketAddr) -> io::Result<Self> {
        Ok(self.clone())
    }
}

impl<S: Socket> Socket for Shared<S> {
    fn local_addr(&self) -> SocketAddr {
        self.0.local_addr()
    }

    fn send(&self, to: SocketAddr, msg: Bytes) -> impl Future<Output = io::Result<()>> + Send {
        self.0.send(to, msg)
    }

    fn recv(&self) -> impl Future<Output = io::Result<(SocketAddr, Bytes)>> + Send {
        self.0.recv()
    }
}
