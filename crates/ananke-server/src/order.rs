//! What the commands have in common that give an order to the node of a file: [`mod@crate::init`] and
//! [`mod@crate::replace`]. Each says in words what the node answers, and ends with an exit code. What is ordered is
//! the nodes' own, and goes on without the command.
// D-310, D-324

use std::net::SocketAddr;
use std::path::Path;
use std::pin::pin;
use std::process::ExitCode;
use std::time::Duration;

use ananke_env::{Clock, Either, Environment, Network, RealEnv, race};
use ananke_shard::identity::head::Kind;
use ananke_shard::identity::{Named, Told};
use bytes::Bytes;

use crate::node::{Exit, by, read};

/// What was ordered is done.
pub(crate) const DONE: u8 = 0;
/// The order is refused for good.
pub(crate) const REFUSED: u8 = 1;
/// The node has said nothing new for as long as the command waits.
const WAITED: u8 = 3;

const SECOND: Duration = Duration::from_secs(1);

/// How long a node may be silent before it gets the order again. One that has it speaks each second.
const SILENT: Duration = Duration::from_secs(3);

/// An exit code with its reason.
pub(crate) type Ended = (u8, String);

/// Whom a command asks, as the file has it.
pub(crate) struct Asks {
    pub(crate) path: String,
    pub(crate) data: String,
    pub(crate) id: u64,
    pub(crate) nodes: Vec<(u64, SocketAddr)>,
}

impl Asks {
    pub(crate) fn at(&self, node: u64) -> Option<SocketAddr> {
        let mut nodes = self.nodes.iter();
        nodes.find(|(id, _)| *id == node).map(|(_, at)| *at)
    }

    /// The words where the node has not said anything for as long as `patience`.
    pub(crate) fn silent(&self, patience: Duration, trouble: Option<std::io::Error>) -> String {
        let (id, seconds) = (self.id, patience.as_secs());
        let at = self.at(id).map_or(String::new(), |at| at.to_string());
        let why = trouble.map_or(String::new(), |error| format!(" ({error})"));
        format!(
            "node {id} at {at} has not answered for {seconds} seconds{why}. See that it runs, that this machine \
             reaches it there, and that it reaches the address of --bind if you gave one, and type this again"
        )
    }
}

/// What a command orders, and how it understands what the node says.
pub(crate) trait Orders {
    fn asks(&self) -> &Asks;

    /// The body of the order.
    fn body(&self) -> Bytes;

    /// The question that the order carries, if it asks one.
    // D-324
    fn question(&self) -> Option<u64> {
        None
    }

    /// Whether the order goes out in this second. `silent` is a node that has said nothing yet, or nothing for three
    /// seconds: one that starts again has forgotten whom to tell.
    fn goes_out(&self, silent: bool) -> bool;

    /// The exit code with which the command ends at this answer, if it does, and the words, if there are any.
    /// `first` says that the node has answered nothing before.
    fn hears(&mut self, told: &Told, first: bool) -> (Option<u8>, String);

    /// The words where the node has said nothing new for as long as `patience`, and `last` before that.
    fn waited(&self, last: &Told, patience: Duration) -> String;
}

/// Reads the file at `path`, gives its node the order that `orders` makes of it, and says what comes of that.
pub(crate) fn run<O: Orders>(
    path: &Path,
    bind: SocketAddr,
    patience: Duration,
    orders: impl FnOnce(&RealEnv, Asks) -> Result<O, Ended>,
) -> ExitCode {
    let ended = RealEnv::run(|env| async move {
        let text = read(env.clone(), path.to_path_buf()).await;
        let file = by(path, text).map_err(|(exit, why)| (exit as u8, why))?;
        let nodes = file.settings.cluster.nodes.iter();
        let asks = Asks {
            path: path.display().to_string(),
            data: file.settings.data.display().to_string(),
            id: file.settings.id.0,
            nodes: nodes.map(|(id, at)| (id.0, *at)).collect(),
        };
        let mut order = orders(&env, asks)?;
        let sock = env.net().bind(bind).await;
        let sock = sock.map_err(|error| (Exit::Address as u8, format!("{bind}: {error}")))?;
        let sock = Named::client(env.clone(), sock);
        gives(&env, &sock, &mut order, patience).await
    });
    match ended {
        Ok(text) => {
            println!("{text}");
            ExitCode::from(DONE)
        }
        Err((code, why)) => {
            eprintln!("{why}");
            ExitCode::from(code)
        }
    }
}

/// Gives the order and hears the node, up to the end of the command.
pub(crate) async fn gives(
    env: &RealEnv,
    sock: &Named<RealEnv>,
    order: &mut impl Orders,
    patience: Duration,
) -> Result<String, Ended> {
    let (body, clock) = (order.body(), env.clock());
    let asks = order.asks();
    let to = asks.at(asks.id);
    let to = to.ok_or_else(|| (Exit::File as u8, format!("{}: no address", asks.path)))?;
    let mut last: Option<Told> = None;
    let mut trouble = None;
    let mut next = clock.now();
    let (mut until, mut quiet) = (next + patience, next);
    loop {
        let now = clock.now();
        if now >= until {
            let why = match &last {
                Some(last) => order.waited(last, patience),
                None => order.asks().silent(patience, trouble),
            };
            return Err((WAITED, why));
        }
        if now >= next {
            if order.goes_out(now >= quiet) {
                trouble = sock.say(to, Kind::Order, 0, &body).await.err();
            }
            next = now + SECOND;
        }
        let due = next.min(until);
        let taken = match race(env, pin!(sock.next()), pin!(clock.sleep_until(due))).await {
            Either::Left(Ok(taken)) => taken,
            Either::Left(Err(_)) => {
                clock.sleep_until(due).await;
                continue;
            }
            Either::Right(()) => continue,
        };
        let is_told = taken.head.is_some_and(|head| head.kind == Kind::Told);
        // The answer to a command of before can come late, where both have the same --bind.
        let another = |told: &Told| matches!(*told, Told::Unsettled(question, _) if order.question() != Some(question));
        let Some(told) = Told::decode(&taken.body).filter(|told| is_told && !another(told)) else {
            continue;
        };
        let now = clock.now();
        quiet = now + SILENT;
        if last.as_ref() == Some(&told) {
            continue;
        }
        until = now + patience;
        match order.hears(&told, last.is_none()) {
            (Some(DONE), text) => return Ok(text),
            (Some(code), why) => return Err((code, why)),
            (None, text) if text.is_empty() => {}
            (None, text) => println!("{text}"),
        }
        last = Some(told);
    }
}
