//! `ananke-server init`: the order with which a person founds a cluster of three nodes.
//!
//! [`run`] gives it to the node whose file it reads and says in words what that one answers, until the node
//! is a member or refuses. The founding is the nodes' own and goes on without this command.
// D-310

use std::net::SocketAddr;
use std::path::Path;
use std::process::ExitCode;
use std::time::Duration;

use ananke_shard::identity::{Asked, Order, Told};
use bytes::Bytes;

use crate::node::both;
use crate::order::{self, Asks, DONE, Orders, REFUSED};

/// What the program's help says of the exit codes.
pub const EXIT_CODES: &str = "It is for three nodes that have never had data. Where one of them had data before, its \
                              disk may not be mounted, so look there first. Exit codes: 0 the node is a member of \
                              its cluster, 1 it refuses, 3 it said nothing new for as long as --patience, 10 the \
                              file is not right, 20 the address of --bind cannot be used";

/// Orders the node of the file at `path` to found its cluster, and says what comes of it.
#[must_use]
pub fn run(path: &Path, bind: SocketAddr, give_up: Option<u64>, patience: Duration) -> ExitCode {
    order::run(path, bind, patience, |_, asks| {
        Ok(Init {
            asks,
            give_up,
            founds: false,
        })
    })
}

/// The order `init`.
struct Init {
    asks: Asks,
    give_up: Option<u64>,
    /// Whether the node has said that it founds. The founding stands on its disk then, and the order never goes out
    /// again: each one that the node takes begins another founding.
    founds: bool,
}

impl Orders for Init {
    fn asks(&self) -> &Asks {
        &self.asks
    }

    fn body(&self) -> Bytes {
        let (order, give_up) = (Order::Init, self.give_up);
        Asked { order, give_up }.encode()
    }

    fn goes_out(&self, silent: bool) -> bool {
        !self.founds && silent
    }

    fn hears(&mut self, told: &Told, first: bool) -> (Option<u8>, String) {
        self.founds |= matches!(told, Told::Founds(_));
        self.means(told, first)
    }

    fn waited(&self, last: &Told, patience: Duration) -> String {
        let (id, seconds) = (self.asks.id, patience.as_secs());
        let how = if self.founds {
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

impl Init {
    /// The exit code with which the command ends at this answer, if it does, and the words. `first` says that
    /// the node has answered nothing before.
    fn means(&self, told: &Told, first: bool) -> (Option<u8>, String) {
        let (id, path, data) = (self.asks.id, &self.asks.path, &self.asks.data);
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
                    .asks
                    .at(node)
                    .map_or(String::new(), |at| format!(" at {at}"));
                refused(format!(
                    "node {id} does not take this order. Ask node {node}{at}, with the file of node {node}: it \
                     is the first of the three. But only if none of the three has ever had data: else a disk may \
                     not be mounted, so look there first"
                ))
            }
            Told::Member(node, cluster) => refused(format!(
                "node {node} belongs to cluster {cluster}, so no other one is founded with it. If node {id} was \
                 in that cluster and its disk is lost for good, put this new one in its place: ananke-server \
                 replace {id} --config {path}. Else the two other nodes of that cluster come first: their \
                 disks may not be mounted, so look there and start them on their own disks, and node {node} goes \
                 on with them. Only where nothing was ever written to cluster {cluster}, and none of them has \
                 the list of it any more, move the data directory of node {node} to another place and type this \
                 again"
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
            // D-324
            Told::Replaces(..) | Told::Unsettled(..) => refused(format!(
                "node {id} is taking the place of its lost disk, and founds nothing beside that. To see how far \
                 it is, type: ananke-server replace {id} --config {path}"
            )),
            Told::Unknown => refused(format!(
                "node {id} runs a version that does not know this order. Take the ananke-server of that \
                 version"
            )),
        }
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
        let init = |founds| Init {
            asks: Asks {
                path: "/etc/node-1.toml".to_owned(),
                data: "/disk/ananke".to_owned(),
                id: 1,
                nodes: vec![(1, at(71)), (2, at(72)), (3, at(73))],
            },
            give_up: None,
            founds,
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
                Told::NotFirst(2),
                true,
                Some(1),
                [
                    "only if none of the three has ever had data",
                    "a disk may not be mounted, so look there first",
                ],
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
                Told::Member(2, 9),
                true,
                Some(1),
                [
                    "disks may not be mounted, so look there",
                    "Only where nothing was ever written to cluster 9",
                ],
            ),
            (
                Told::Member(2, 9),
                false,
                Some(1),
                ["lost for good", "replace 1 --config /etc/node-1.toml."],
            ),
            (
                Told::Replaces(true, None),
                true,
                Some(1),
                [
                    "node 1 is taking the place",
                    "replace 1 --config /etc/node-1.toml",
                ],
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
            let (ends, said) = init(false).hears(&told, first);
            assert_eq!(ends, code, "{told:?}: {said}");
            for word in says {
                assert!(said.contains(word), "{told:?}, {word}: {said}");
            }
            tells_nobody_to_delete(&said);
        }
        let minute = Duration::from_secs(60);
        let silent = init(false).asks.silent(minute, None);
        assert!(
            silent.contains("node 1 at 127.0.0.1:71 has not answered for 60"),
            "{silent}"
        );
        for (founds, how) in [
            (true, "also after a new start"),
            (false, "as long as it runs"),
        ] {
            let said = init(founds).waited(&Told::Waits(3, 0), minute);
            for word in ["answer of node 3", "by itself", how, "typed again"] {
                assert!(said.contains(word), "{word}: {said}");
            }
            tells_nobody_to_delete(&said);
        }
    }
}
