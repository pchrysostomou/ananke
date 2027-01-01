//! `ananke-server init`: the order with which a person founds a cluster of three nodes.
//!
//! [`run`] gives it to the node whose file it reads and says in words what that one answers, until the node
//! is a member or refuses. The founding is the nodes' own and goes on without this command.
// D-310

use std::net::SocketAddr;
use std::path::Path;
use std::pin::pin;
use std::process::ExitCode;
use std::time::Duration;

use ananke_env::{Clock, Either, Environment, Network, RealEnv, race};
use ananke_shard::identity::head::Kind;
use ananke_shard::identity::{Asked, Named, Order, Told};

use crate::node::{Exit, both, by, read};

/// The node is a member of its cluster.
const DONE: u8 = 0;
/// The node refuses the order for good.
const REFUSED: u8 = 1;
/// The node has said nothing new for as long as the command waits.
const WAITED: u8 = 3;

/// What the program's help says of the exit codes.
pub const EXIT_CODES: &str = "Exit codes: 0 the node is a member of its cluster, 1 it refuses, 3 it said \
                              nothing new for as long as --patience, 10 the file is not right, 20 the \
                              address of --bind cannot be used";

const SECOND: Duration = Duration::from_secs(1);

/// How long a node may be silent before it gets the order again. One that has it speaks each second.
const SILENT: Duration = Duration::from_secs(3);

/// Orders the node of the file at `path` to found its cluster, and says what comes of it.
#[must_use]
pub fn run(path: &Path, bind: SocketAddr, give_up: Option<u64>, patience: Duration) -> ExitCode {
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
        let sock = env.net().bind(bind).await;
        let sock = sock.map_err(|error| (Exit::Address as u8, format!("{bind}: {error}")))?;
        let sock = Named::client(env.clone(), sock);
        asks.founds(&env, &sock, give_up, patience).await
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

/// Whom the command asks, as the file has it.
struct Asks {
    path: String,
    data: String,
    id: u64,
    nodes: Vec<(u64, SocketAddr)>,
}

impl Asks {
    /// Gives the order and hears the node, up to the end of the command.
    ///
    /// The order goes out each second until the node says something, and again where it falls silent, since a
    /// node that starts again has forgotten it. Once the node has said that it founds, the founding stands
    /// on its disk and the order never goes out again: each one that it takes begins another founding.
    async fn founds(
        &self,
        env: &RealEnv,
        sock: &Named<RealEnv>,
        give_up: Option<u64>,
        patience: Duration,
    ) -> Result<String, (u8, String)> {
        let order = Order::Init;
        let (order, clock) = (Asked { order, give_up }.encode(), env.clock());
        let to = self.at(self.id);
        let to = to.ok_or_else(|| (Exit::File as u8, format!("{}: no address", self.path)))?;
        let mut last: Option<Told> = None;
        let (mut founds, mut trouble) = (false, None);
        let mut next = clock.now();
        let (mut until, mut quiet) = (next + patience, next);
        loop {
            let now = clock.now();
            if now >= until {
                return Err((
                    WAITED,
                    self.waited(last.as_ref(), founds, patience, trouble),
                ));
            }
            if now >= next {
                if !founds && now >= quiet {
                    trouble = sock.say(to, Kind::Order, 0, &order).await.err();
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
            let Some(told) = Told::decode(&taken.body).filter(|_| is_told) else {
                continue;
            };
            let now = clock.now();
            quiet = now + SILENT;
            if last.as_ref() == Some(&told) {
                continue;
            }
            until = now + patience;
            match self.means(&told, last.is_none()) {
                (Some(DONE), text) => return Ok(text),
                (Some(code), why) => return Err((code, why)),
                (None, text) => println!("{text}"),
            }
            founds |= matches!(told, Told::Founds(_));
            last = Some(told);
        }
    }

    fn at(&self, node: u64) -> Option<SocketAddr> {
        let mut nodes = self.nodes.iter();
        nodes.find(|(id, _)| *id == node).map(|(_, at)| *at)
    }

    /// The exit code with which the command ends at this answer, if it does, and the words. `first` says that
    /// the node has answered nothing before.
    fn means(&self, told: &Told, first: bool) -> (Option<u8>, String) {
        let (id, path, data) = (self.id, &self.path, &self.data);
        let refused = |why: String| (Some(REFUSED), why);
        match *told {
            Told::Founds(cluster) => (None, format!("node {id} founds cluster {cluster}")),
            Told::Waits(one, other) => {
                let whom = both(one, other);
                let text = whom.map_or(format!("node {id} has the answers of both others"), |whom| {
                    format!("node {id} waits for an answer of {whom}: see that each of the three runs")
                });
                (None, text)
            }
            Told::Member(node, cluster) if node == id && first => (
                Some(DONE),
                format!(
                    "node {id} was a member of cluster {cluster} already, and nothing was done"
                ),
            ),
            Told::Member(node, cluster) if node == id => (
                Some(DONE),
                format!("cluster {cluster} is founded, and node {id} is a member of it"),
            ),
            Told::NotFirst(node) => {
                let at = self
                    .at(node)
                    .map_or(String::new(), |at| format!(" at {at}"));
                refused(format!(
                    "node {id} does not take this order. Ask node {node}{at}, with the file of node {node}: it \
                     is the first of the three"
                ))
            }
            Told::Member(node, cluster) => refused(format!(
                "node {node} belongs to cluster {cluster}, so no other one is founded with it. The two other \
                 nodes of that cluster come first: start them on their own disks, and node {node} goes on \
                 with them. Only where none of them has the list of cluster {cluster} any more, move the \
                 data directory of node {node} to another place and type this again"
            )),
            Told::OtherFounding(node) => refused(format!(
                "the file of node {node} has another part [cluster] than the one of node {id}. Make that part \
                 the same in the files of all three, start node {node} again, and type this again"
            )),
            Told::Held(node, cluster) if node == id => refused(format!(
                "the disk of node {id} at {data} belongs to cluster {cluster}, which another node has begun to \
                 found, and {path} may be the wrong file for it. See whose disk is mounted there and which \
                 file is its own, set that right, and start the node again"
            )),
            Told::Held(node, cluster) => refused(format!(
                "node {node} has the list of cluster {cluster} from another node {id}, one with another disk. \
                 Look for that machine first: if it is there, two of them run as node {id}, so stop the wrong \
                 one. Only if its disk is gone for good, type: ananke-server init --config {path} --give-up \
                 {cluster}"
            )),
            Told::TooMany => refused(format!(
                "node {id} has given up as many clusters as it can keep in {data}/NODE, and founds no other \
                 one"
            )),
            Told::OtherNode(node) => refused(format!(
                "this is node {node}, and the order is for another one"
            )),
            Told::Unknown => refused(format!(
                "node {id} runs a version that does not know this order. Take the ananke-server of that \
                 version"
            )),
        }
    }

    /// The words where the node has said nothing new for as long as `patience`.
    fn waited(
        &self,
        last: Option<&Told>,
        founds: bool,
        patience: Duration,
        trouble: Option<std::io::Error>,
    ) -> String {
        let (id, seconds) = (self.id, patience.as_secs());
        let Some(last) = last else {
            let at = self.at(id).map_or(String::new(), |at| at.to_string());
            let why = trouble.map_or(String::new(), |error| format!(" ({error})"));
            return format!(
                "node {id} at {at} has not answered for {seconds} seconds{why}. See that it runs and that it \
                 reaches the address of --bind, and type this again"
            );
        };
        let how = if founds {
            "also after a new start"
        } else {
            "as long as it runs"
        };
        format!(
            "nothing new for {seconds} seconds. The last was: {}. Node {id} goes on with the founding by \
             itself, {how}, and this command can be typed again",
            self.means(last, false).1
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::node::tells_nobody_to_delete;

    /// Each answer has its exit code, or none where the command goes on, and says what a person needs.
    #[test]
    fn each_answer_has_its_code_and_its_words() {
        let at = |port| SocketAddr::from(([127, 0, 0, 1], port));
        let asks = Asks {
            path: "/etc/node-1.toml".to_owned(),
            data: "/disk/ananke".to_owned(),
            id: 1,
            nodes: vec![(1, at(71)), (2, at(72)), (3, at(73))],
        };
        let again = "--config /etc/node-1.toml --give-up 9";
        for (told, first, code, says) in [
            (Told::Founds(9), true, None, ["node 1 founds", "cluster 9"]),
            (Told::Waits(2, 3), true, None, ["of nodes 2 and 3", "runs"]),
            (Told::Waits(3, 0), false, None, ["of node 3:", "runs"]),
            (Told::Waits(0, 0), false, None, ["node 1", "both others"]),
            (
                Told::Member(1, 9),
                true,
                Some(0),
                ["cluster 9", "nothing was done"],
            ),
            (
                Told::Member(1, 9),
                false,
                Some(0),
                ["cluster 9 is founded", "node 1"],
            ),
            (
                Told::NotFirst(2),
                true,
                Some(1),
                ["Ask node 2 at", "127.0.0.1:72,"],
            ),
            (
                Told::NotFirst(7),
                true,
                Some(1),
                ["Ask node 7,", "file of node 7"],
            ),
            (
                Told::Member(2, 9),
                false,
                Some(1),
                ["node 2 belongs to cluster 9", "come first"],
            ),
            (
                Told::Member(2, 9),
                false,
                Some(1),
                ["none of them has the list", "move"],
            ),
            (
                Told::OtherFounding(3),
                false,
                Some(1),
                ["node 3 has another part [cluster]", "start node 3"],
            ),
            (
                Told::Held(2, 9),
                false,
                Some(1),
                ["Look for that machine first", again],
            ),
            (
                Told::Held(1, 9),
                false,
                Some(1),
                ["/disk/ananke belongs to cluster 9", "wrong file"],
            ),
            (
                Told::TooMany,
                false,
                Some(1),
                ["given up as many", "/disk/ananke/NODE"],
            ),
            (
                Told::OtherNode(3),
                false,
                Some(1),
                ["this is node 3", "for another one"],
            ),
            (
                Told::Unknown,
                true,
                Some(1),
                ["does not know this order", "version"],
            ),
        ] {
            let (ends, said) = asks.means(&told, first);
            assert_eq!(ends, code, "{told:?}: {said}");
            for word in says {
                assert!(said.contains(word), "{told:?}, {word}: {said}");
            }
            tells_nobody_to_delete(&said);
        }
        let minute = Duration::from_secs(60);
        let silent = asks.waited(None, false, minute, None);
        assert!(
            silent.contains("node 1 at 127.0.0.1:71 has not answered for 60"),
            "{silent}"
        );
        for (founds, how) in [
            (true, "also after a new start"),
            (false, "as long as it runs"),
        ] {
            let said = asks.waited(Some(&Told::Waits(3, 0)), founds, minute, None);
            for word in ["answer of node 3", "by itself", how, "typed again"] {
                assert!(said.contains(word), "{word}: {said}");
            }
            tells_nobody_to_delete(&said);
        }
    }
}
