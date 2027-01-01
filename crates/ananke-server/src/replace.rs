//! `ananke-server replace`: the order with which a person puts a new disk in the place of a lost one.
//!
//! [`run`] gives it to the node whose file it reads, which runs on the new disk and waits. It says in words for what
//! that one waits, when the old disk is worthless, and in how many ranges the node is not settled, until there is
//! none. The steps are the node's own and go on without this command, and whoever types it again hears how far they
//! are.
// D-324

use std::net::SocketAddr;
use std::path::Path;
use std::process::ExitCode;
use std::time::Duration;

use ananke_env::{Environment, Rng};
use ananke_shard::identity::replacing::Waits;
use ananke_shard::identity::{Replaces, Told};
use bytes::Bytes;

use crate::node::both;
use crate::order::{self, Asks, DONE, Orders, REFUSED};

/// What the program's help says of the exit codes.
pub const EXIT_CODES: &str = "Exit codes: 0 this node is settled, 1 it refuses, 3 it said nothing new for as long \
                              as --patience, 10 the file is not right, 20 the address of --bind cannot be used. \
                              This node does not know how the others are: another disk may be replaced once this \
                              command has ended with 0 at the machine of the node that was replaced last";

/// What the program's help says of `--disk-is-gone`.
pub const DISK_IS_GONE: &str = "The lost disk is gone for good, and its node takes its place also beside one that \
                                is not settled. Ranges in which that one is not settled stand still for good \
                                then, and only a backup brings them back. This command says when it needs that";

/// Orders the node of the file at `path`, which has to be `node`, to take the place of its lost disk, and says what
/// comes of it. `gone` is the person's word that the disk cannot be read any more.
#[must_use]
pub fn run(path: &Path, node: u64, bind: SocketAddr, gone: bool, patience: Duration) -> ExitCode {
    order::run(path, bind, patience, |env, asks| {
        if node != asks.id {
            let (path, id) = (&asks.path, asks.id);
            let why = format!(
                "{path} is the file of node {id}, and this order is for node {node}. Type it at the machine of the \
                 node whose disk is lost, with its number and its own file"
            );
            return Err((REFUSED, why));
        }
        let question = env.rng().next_u64().max(1);
        Ok(Replace::new(asks, gone, question))
    })
}

/// The order `replace`.
struct Replace {
    asks: Asks,
    gone: bool,
    /// The question of this command. A member counts anew for it in how many ranges it is not settled, so no number
    /// of before the command ends it.
    question: u64,
    /// Whether the node has said that its new store is written.
    begun: bool,
    /// Whether the node has said that it has its place. From then on it answers each question and says nothing by
    /// itself.
    member: bool,
    /// Whether the node has said what only one with a new disk says: that it takes its place, or that it is not
    /// settled yet. One that has lost nothing is settled as well and does not know how the others are, so without
    /// this its 0 is no word for the next disk.
    on_its_way: bool,
}

impl Orders for Replace {
    fn asks(&self) -> &Asks {
        &self.asks
    }

    fn body(&self) -> Bytes {
        let (node, gone) = (self.asks.id, self.gone);
        Replaces { node, gone }.asking(self.question)
    }

    fn question(&self) -> Option<u64> {
        Some(self.question)
    }

    /// An order that comes again goes on with the store that was drawn.
    fn goes_out(&self, silent: bool) -> bool {
        silent || self.member
    }

    fn hears(&mut self, told: &Told, first: bool) -> (Option<u8>, String) {
        let means = self.means(told, first);
        self.on_its_way |= match *told {
            Told::Replaces(..) => true,
            Told::Unsettled(_, ranges) => ranges.is_some_and(|ranges| ranges > 0),
            _ => false,
        };
        match *told {
            Told::Replaces(begun, _) => self.begun |= begun,
            Told::Member(..) | Told::Unsettled(..) => self.member = true,
            _ => {}
        }
        means
    }

    fn waited(&self, last: &Told, patience: Duration) -> String {
        let (id, seconds) = (self.asks.id, patience.as_secs());
        let last = match self.means(last, false).1 {
            said if said.is_empty() => said,
            said => format!(" The last was: {said}."),
        };
        let how = if self.begun || self.member {
            "also after a new start"
        } else {
            "as long as it runs"
        };
        let goes = if self.gone && (self.begun || self.member) {
            format!(
                "Ranges in which another node was not settled either stand still for good, and only a backup brings \
                 them back. In the others node {id}"
            )
        } else {
            format!("Node {id}")
        };
        format!(
            "nothing new for {seconds} seconds.{last} {goes} goes on by itself, {how}, and this command can be \
             typed again"
        )
    }
}

impl Replace {
    fn new(asks: Asks, gone: bool, question: u64) -> Self {
        Self {
            asks,
            gone,
            question,
            begun: false,
            member: false,
            on_its_way: false,
        }
    }

    /// The other nodes of the file, in words.
    fn others(&self) -> String {
        let ids = self.asks.nodes.iter().map(|(id, _)| *id);
        let others: Vec<u64> = ids.filter(|id| *id != self.asks.id).collect();
        match others[..] {
            [one, other] => both(one, other).unwrap_or_default(),
            _ => "the others".to_owned(),
        }
    }

    /// The exit code with which the command ends at this answer, if it does, and the words. `first` says that the
    /// node has answered nothing before.
    fn means(&self, told: &Told, first: bool) -> (Option<u8>, String) {
        let (id, path, others) = (self.asks.id, &self.asks.path, self.others());
        let refused = |why: String| (Some(REFUSED), why);
        let wrong = |node: u64| {
            let at = self.asks.at(id).map_or(String::new(), |at| at.to_string());
            refused(format!(
                "node {node} answers at {at}, and not node {id}. See that {path} is the file of the node that runs \
                 there, and that it has the right address of node {id}"
            ))
        };
        let placed = format!("node {id} has its place with a new store, and the others fill it");
        match *told {
            Told::Replaces(false, Some(waits)) if waits.ends() => refused(self.waits(waits, false)),
            Told::Replaces(begun, waits) => {
                let asks = format!(
                    "node {id} asks {others}, and listens for ten seconds whether the old node {id} still runs"
                );
                let until = if self.gone {
                    "Ranges in which another node is not settled stand still for good from now on, and only a \
                     backup brings them back"
                        .to_owned()
                } else {
                    format!(
                        "Until node {id} has its place the cluster runs on {others}, as it has since that disk was \
                         lost"
                    )
                };
                let begins = format!(
                    "from here on the old disk of node {id} is worthless: keep it out of every node. {until}"
                );
                let lines = [
                    (first && !begun).then_some(asks),
                    (begun && !self.begun).then_some(begins),
                    waits.map(|waits| self.waits(waits, begun)),
                ];
                let lines: Vec<String> = lines.into_iter().flatten().collect();
                (None, lines.join("\n"))
            }
            Told::Member(node, _) if node != id => wrong(node),
            Told::OtherNode(node) => wrong(node),
            // A node of this version says it once, as it gets its place. An older member says nothing else.
            Told::Member(..) if first => {
                let text = format!(
                    "node {id} is a member already, and does not say whether it is settled"
                );
                (None, text)
            }
            Told::Member(..) => (None, placed),
            Told::Unsettled(_, ranges) => {
                let before = match (first, self.member) {
                    (true, _) => {
                        format!("node {id} has its place, and this command has changed nothing\n")
                    }
                    (false, false) => placed + "\n",
                    (false, true) => String::new(),
                };
                let count = match ranges {
                    None => "does not know yet in how many ranges it waits for its word".to_owned(),
                    Some(0) if self.on_its_way => {
                        "is settled: another disk may be replaced now".to_owned()
                    }
                    Some(0) => "is settled, and does not know how the others are. Another disk may be replaced \
                                only once the node that was replaced last says at its own machine that it is \
                                settled. To ask it, type there: ananke-server replace NUMBER --config FILE, with \
                                its number and its file"
                        .to_owned(),
                    Some(1) => "waits for its word in 1 range".to_owned(),
                    Some(ranges) => format!("waits for its word in {ranges} ranges"),
                };
                let settled = ranges == Some(0);
                (
                    settled.then_some(DONE),
                    format!("{before}node {id} {count}"),
                )
            }
            Told::Founds(cluster) => refused(format!(
                "node {id} takes part in the founding of cluster {cluster}, so this disk takes no other one's place. \
                 If the three nodes have had a cluster before, their disks may not be mounted: stop them and look \
                 there. Else the founding goes on by itself once each of the three nodes runs"
            )),
            Told::Unknown => refused(format!(
                "node {id} runs a version that cannot put a new disk in the place of a lost one. Start it with a \
                 version that can"
            )),
            // What a founding says to its own order alone.
            Told::NotFirst(_)
            | Told::OtherFounding(_)
            | Told::Held(..)
            | Told::TooMany
            | Told::Waits(..) => (None, String::new()),
        }
    }

    /// The words for each reason to wait, and for those where waiting is of no use. `begun` says that the new store
    /// is written, so that nobody is told any more to put the old disk back.
    fn waits(&self, waits: Waits, begun: bool) -> String {
        let (id, path, others) = (self.asks.id, &self.asks.path, self.others());
        match waits {
            Waits::Beyond => format!(
                "node {id} is none of the three that have founded its cluster, and this version puts a new disk in \
                 the place of one of those alone"
            ),
            Waits::AnotherCluster(node) => format!(
                "the file of node {node} has another part [cluster] than {path}. Either that is the wrong file for \
                 this machine, or one of the two is not right. The three numbers and the ranges have to be the same in \
                 the files of all three, and an address may differ. Set that right, start the nodes whose files were \
                 changed again, and type this again"
            ),
            Waits::NoCluster => format!(
                "{others} belong to no cluster, so node {id} has no place to take. Both have no data, and their \
                 disks may not be mounted: stop both nodes and look there. With the disks that they had they are \
                 members again. Only three nodes that have never had data are founded, with: ananke-server init"
            ),
            Waits::TwoClusters => format!(
                "{others} are members of two clusters. See which of them runs with a wrong file or on a disk that \
                 is not its own, set that right, and type this again"
            ),
            Waits::Answer(node) => {
                let at = self.asks.at(node);
                let at = at.map_or(String::new(), |at| format!(" at {at}"));
                format!(
                    "node {id} waits for an answer of node {node}{at}: see that it runs, and that the two reach each \
                     other"
                )
            }
            Waits::NoMember(node) => {
                let back = if begun {
                    format!(
                        "the old disk of node {node}. The one of node {id} stays out of every node"
                    )
                } else {
                    "one of the two old ones".to_owned()
                };
                format!(
                    "node {node} is no member now: it has no data, or is at a founding, or takes the place of a lost \
                     disk itself. Without data its disk may not be mounted, so look there first. Node {id} goes on \
                     once it is one. If the disk of node {node} is lost as well, no \
                     new disk helps: put back {back}"
                )
            }
            Waits::OldStore(node) => format!(
                "an old disk of node {node} answers, whose place another one has. Stop that one, and start node \
                 {node} on the disk that has its place"
            ),
            // One that has just started does not know it for a moment. The word that has its price is for who waits
            // beside a number.
            Waits::Unsettled(node, None) => format!(
                "node {node} does not know yet whether it is settled, or runs a version that cannot say it. Wait, and \
                 node {id} goes on by itself once node {node} says that it is settled. If nothing else comes, see \
                 that node {node} runs this version and reaches the others"
            ),
            Waits::Unsettled(node, Some(ranges)) => {
                let is = match ranges {
                    1 => format!("node {node} is not settled in 1 range yet"),
                    ranges => format!("node {node} is not settled in {ranges} ranges yet"),
                };
                let back = if begun {
                    String::new()
                } else {
                    format!("If the disk of node {id} can still be read, put it back and wait. ")
                };
                format!(
                    "{is}. {back}Node {id} goes on by itself once node {node} is settled. Only if the disk of node \
                     {id} is gone for good and node {node} comes no further, there is another way, and it has its \
                     price: ranges in which node {node} is not settled stand still for good then, and only a backup \
                     brings them back. That way is: ananke-server replace {id} --config {path} --disk-is-gone"
                )
            }
            Waits::OldRuns(node) => format!(
                "node {node} has heard the old node {id} less than ten seconds ago. If that one still runs, look for \
                 it and stop it: node {id} goes on once nobody has heard it for ten seconds"
            ),
            Waits::Quiet => format!(
                "{others} have answered, and node {id} listens for ten seconds whether the old node {id} still runs"
            ),
            Waits::AnotherStore(node) => format!(
                "node {node} has another new disk of node {id} on its list, so a second machine takes the same place. \
                 Stop one of the two, and the other one goes on"
            ),
            Waits::Behind(node) => format!(
                "node {node} goes by an older list of the three and hears the newer one from the others. Node {id} \
                 goes on by itself then"
            ),
        }
    }
}

#[cfg(test)]
#[path = "replace_tests.rs"]
mod tests;
