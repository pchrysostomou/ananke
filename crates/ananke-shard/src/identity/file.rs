//! The file `NODE`: a text that says who a node is, for a person to read as well.
//!
//! ```text
//! ananke node 1
//! node 3
//! cluster 5f3a9c0d11e2b7a4
//! store 91ab03c2d4e5f607
//! count 2
//! run 17 9c0d11e2
//! state member
//! rebuilt no
//! founding 1a2b3c4d
//! peer 1 count 1 store 77e0a1b2c3d4e5f6 run 40 03fa77b1 at 10.0.0.1:7101
//! gave-up 81c0de5511aa9f02
//! crc 0a1b2c3d
//! ```
//!
//! The first line has the number of the file's form, and the last one the CRC-32C of the lines
//! before it. The whole stands in the file twice, since a disk can change a byte: one whole copy is
//! enough, and the next write makes both whole again. A file with no whole copy is damaged, and
//! nothing repairs it. But where it says in its first line that it has a higher form, a later
//! version has written it, and it is never called damaged.
// D-306

use std::collections::BTreeMap;
use std::fmt::{self, Write as _};

use ananke_raft::store::form_number;
use ananke_storage::crc32c::crc32c;

use super::Variant;

/// The file's name in the data directory.
pub const FILE: &str = "NODE";

/// The name that a new one has until it is whole on the disk. Whoever reads passes over it.
pub const FILE_NEW: &str = "NODE.new";

/// The form that this version writes and reads.
pub const FORM: u32 = 1;

/// How the first line begins; the form's number follows.
const FIRST: &str = "ananke node ";

/// How the last line of a copy begins.
const SUM: &str = "crc ";

/// The length of that line: eight digits and its end.
const SUM_LEN: usize = SUM.len() + 9;

/// The most bytes that an address has.
const AT_MAX: usize = 255;

/// How often a store was started, and a random number of its last start.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Run {
    /// How often.
    pub count: u64,
    /// The number that this start has drawn. An older copy of the disk that is started as often
    /// has another one.
    pub random: u32,
}

/// The order that a node which is no member yet is carrying out.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Order {
    /// `init`: a new cluster.
    Init,
    /// `replace N`: this disk takes the place of one that is lost.
    Replace,
    /// A disk that was filled from a backup. No version can do it yet.
    Restore,
    /// `add`: one more node.
    Add,
}

impl Order {
    /// Every order.
    pub const ALL: [Order; 4] = [Order::Init, Order::Replace, Order::Restore, Order::Add];

    /// Its name in `NODE`.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Order::Init => "init",
            Order::Replace => "replace",
            Order::Restore => "restore",
            Order::Add => "add",
        }
    }
}

/// What a node is in its cluster.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Standing {
    /// It has a place, and its engine was whole when this was written.
    Member,
    /// It has none yet and is carrying out an order. Nothing it did counts for anybody.
    Joining(Order),
}

/// What a node knows of another one, or of itself.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Peer {
    /// How many stores this node's number has had.
    pub count: u64,
    /// The last of them.
    pub store: u64,
    /// The newest start of it that was heard of.
    pub run: Run,
    /// Where to send to it. It says nothing about who it is.
    pub at: String,
}

/// What `NODE` says.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeFile {
    /// The node's number in the cluster.
    pub node: u64,
    /// The cluster's.
    pub cluster: u64,
    /// The number that this disk has drawn.
    pub store: u64,
    /// How many stores the node's number has had, with this one.
    pub count: u64,
    /// How often this one was started.
    pub run: Run,
    /// Whether it is a member.
    pub standing: Standing,
    /// Whether the engine in use was built after a loss. What the lost one had promised is in none of
    /// its replicas then, so each one that it has or gets is silent until the loss is settled (D-035).
    // D-309
    pub rebuilt: bool,
    /// The digest of the cluster's part of the configuration that it was made with.
    pub founding: u32,
    /// Every node that this one knows, itself too. The counts and the stores of the three that founded the cluster
    /// are *the list*, and each of the others counts only by the store on its line here as well.
    // D-327
    pub peers: BTreeMap<u64, Peer>,
    /// The clusters that this node had begun to found and has given up.
    pub gave_up: Vec<u64>,
}

/// What a file by the name [`FILE`] says.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Read {
    /// One copy is whole, or both are.
    Whole(NodeFile),
    /// None is.
    Damaged,
    /// None is, and a later version has written the file, in this form.
    Later(u32),
}

impl fmt::Display for Run {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {:08x}", self.count, self.random)
    }
}

impl NodeFile {
    /// The file's bytes: the text with its sum, twice.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let mut copy = self.text();
        let sum = crc32c(copy.as_bytes());
        copy += &format!("{SUM}{sum:08x}\n");
        copy.repeat(2).into_bytes()
    }

    /// The same node at its next start, which has drawn `random`.
    #[must_use]
    pub fn started(mut self, random: u32) -> Self {
        self.run = Run {
            count: self.run.count.saturating_add(1),
            random,
        };
        if let Some(itself) = self.peers.get_mut(&self.node) {
            itself.run = self.run;
        }
        self
    }

    /// One copy without its last line.
    fn text(&self) -> String {
        let mut text = format!(
            "{FIRST}{FORM}\nnode {}\ncluster {:016x}\nstore {:016x}\ncount {}\nrun {}\n",
            self.node, self.cluster, self.store, self.count, self.run
        );
        // Writing into a string does not fail.
        let _ = match self.standing {
            Standing::Member => writeln!(text, "state member"),
            Standing::Joining(order) => writeln!(text, "state joining {}", order.as_str()),
        };
        let rebuilt = if self.rebuilt { "yes" } else { "no" };
        let _ = writeln!(text, "rebuilt {rebuilt}\nfounding {:08x}", self.founding);
        for (node, peer) in &self.peers {
            let Peer {
                count,
                store,
                run,
                at,
            } = peer;
            let _ = writeln!(
                text,
                "peer {node} count {count} store {store:016x} run {run} at {at}"
            );
        }
        for cluster in &self.gave_up {
            let _ = writeln!(text, "gave-up {cluster:016x}");
        }
        text
    }

    /// What `text` says, if all of it can be read.
    fn parse(text: &str) -> Option<Self> {
        let mut lines = text.strip_suffix('\n')?.split('\n');
        let mut field = |name: &str| lines.next()?.strip_prefix(name)?.strip_prefix(' ');
        if field("ananke node")? != FORM.to_string() {
            return None;
        }
        let mut file = NodeFile {
            node: field("node")?.parse().ok()?,
            cluster: number(field("cluster")?)?,
            store: number(field("store")?)?,
            count: field("count")?.parse().ok()?,
            run: {
                let (count, random) = field("run")?.split_once(' ')?;
                run(count, random)?
            },
            standing: match field("state")? {
                "member" => Standing::Member,
                state => {
                    let name = state.strip_prefix("joining ")?;
                    let order = Order::ALL
                        .into_iter()
                        .find(|order| order.as_str() == name)?;
                    Standing::Joining(order)
                }
            },
            rebuilt: match field("rebuilt")? {
                "yes" => true,
                "no" => false,
                _ => return None,
            },
            founding: u32::from_str_radix(field("founding")?, 16).ok()?,
            peers: BTreeMap::new(),
            gave_up: Vec::new(),
        };
        for line in lines {
            if let Some(cluster) = line.strip_prefix("gave-up ") {
                file.gave_up.push(number(cluster)?);
                continue;
            }
            let words: Vec<&str> = line.split(' ').collect();
            let &[
                "peer",
                node,
                "count",
                count,
                "store",
                store,
                "run",
                runs,
                random,
                "at",
                at,
            ] = words.as_slice()
            else {
                return None;
            };
            let blank = at.is_empty() || at.chars().any(char::is_whitespace);
            if blank || at.len() > AT_MAX {
                return None;
            }
            let peer = Peer {
                count: count.parse().ok()?,
                store: number(store)?,
                run: run(runs, random)?,
                at: at.to_owned(),
            };
            file.peers.insert(node.parse().ok()?, peer);
        }
        Some(file)
    }
}

/// A number that a disk or a cluster has drawn, which is never 0.
fn number(digits: &str) -> Option<u64> {
    let number = u64::from_str_radix(digits, 16).ok()?;
    (number != 0).then_some(number)
}

/// The two words of a [`Run`].
fn run(count: &str, random: &str) -> Option<Run> {
    Some(Run {
        count: count.parse().ok()?,
        random: u32::from_str_radix(random, 16).ok()?,
    })
}

/// What a file that holds `bytes` says.
#[must_use]
pub fn read(bytes: &[u8], variant: Variant) -> Read {
    let starts = starts(bytes);
    if let Some(node) = starts.iter().find_map(|&start| copy(&bytes[start..])) {
        return Read::Whole(node);
    }
    let forms = starts
        .iter()
        .filter_map(|&start| form_number(bytes[start..].strip_prefix(FIRST.as_bytes())?));
    match forms.max() {
        Some(form) if form > FORM && variant != Variant::LaterIsDamaged => Read::Later(form),
        _ => Read::Damaged,
    }
}

/// Where a copy can begin: at the beginning, in the middle, and behind each end of a line. The
/// middle counts as well because the byte before the second copy can be a changed one.
fn starts(bytes: &[u8]) -> Vec<usize> {
    let lines = bytes.iter().enumerate().filter(|(_, byte)| **byte == b'\n');
    let behind = lines.map(|(end, _)| end + 1);
    [0, bytes.len() / 2].into_iter().chain(behind).collect()
}

/// The copy that `bytes` begin with, if it is whole: its sum is right, and it says all that a file
/// says, as this version writes it.
fn copy(bytes: &[u8]) -> Option<NodeFile> {
    if !bytes.starts_with(FIRST.as_bytes()) {
        return None;
    }
    let sum_line = format!("\n{SUM}");
    let mut windows = bytes.windows(sum_line.len());
    let end = windows.position(|at| at == sum_line.as_bytes())? + 1;
    let (text, rest) = bytes.split_at(end);
    let sum = crc32c(text);
    if rest.get(..SUM_LEN)? != format!("{SUM}{sum:08x}\n").as_bytes() {
        return None;
    }
    let node = NodeFile::parse(std::str::from_utf8(text).ok()?)?;
    (node.text().as_bytes() == text).then_some(node)
}

#[cfg(test)]
#[path = "file_tests.rs"]
mod tests;
