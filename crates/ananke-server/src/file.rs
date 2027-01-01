//! The file of a node: [`read`] makes a [`NodeFile`] from its text (D-299).
//!
//! It is TOML. `node.toml` beside this crate's manifest is a sample, with each key, what it is for and its
//! default. A key that nobody knows is an error, since a misspelt one would leave a default in force and
//! say nothing. Every error names the line and the key.

use std::collections::BTreeMap;
use std::fmt;
use std::net::SocketAddr;
use std::path::PathBuf;

use ananke_raft::ServerId;
use toml::Spanned;
use toml::de::{DeTable, DeValue};
use tracing::Level;

use crate::settings::{
    Cluster, ELECTION_TIMEOUT_MS, INBOX_MIB, Knob, LOG_MIB, MEMTABLE_MIB, Refused, SNAPSHOT_CAP,
    SNAPSHOT_THRESHOLD, Settings,
};

/// The size of the ballast, in MiB: a file that holds nothing, for an operator to delete when the disk is
/// full. 0 makes none.
///
/// A node on a full disk cannot free space by itself, since a compaction writes its result before it
/// deletes what it has read. That is up to 256 MiB of the engine's first level and the tables that go into
/// it. Twice as much gives the room back that the next start needs.
pub const BALLAST_MIB: Knob = Knob {
    key: "ballast_mib",
    default: 512,
    least: 0,
    most: 1 << 20,
};

/// How many MiB have to be free on the disk at a start. With less the node ends and says so.
pub const MIN_FREE_MIB: Knob = Knob {
    key: "min_free_mib",
    default: 128,
    least: 16,
    most: 1 << 40,
};

/// How long a call to the disk may take, in seconds. Then the node ends, since it would lead its ranges and
/// store nothing.
pub const DISK_CALL_S: Knob = Knob {
    key: "disk_call_s",
    default: 20,
    least: 1,
    most: 600,
};

/// How long the node's one thread may stand in one step before the log says so, in milliseconds.
pub const LONG_STEP_MS: Knob = Knob {
    key: "long_step_ms",
    default: 50,
    least: 1,
    most: 10_000,
};

/// What the file of a node says.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeFile {
    /// What the node is run with.
    pub settings: Settings,
    /// Whether the node may use an address that is not a local one.
    pub insecure_network: bool,
    /// See [`BALLAST_MIB`].
    pub ballast_mib: u64,
    /// See [`MIN_FREE_MIB`].
    pub min_free_mib: u64,
    /// See [`DISK_CALL_S`].
    pub disk_call_s: u64,
    /// See [`LONG_STEP_MS`].
    pub long_step_ms: u64,
    /// The least grave events that the log shows.
    pub log: Level,
}

/// What is wrong with a file.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Wrong {
    /// The line, counted from 1. A key that is missing has none.
    pub line: Option<usize>,
    /// The key, with its part in front: `cluster.nodes`. A text that is not TOML has none.
    pub key: Option<String>,
    /// What is wrong.
    pub reason: String,
}

impl fmt::Display for Wrong {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(line) = self.line {
            write!(f, "line {line}: ")?;
        }
        if let Some(key) = &self.key {
            write!(f, "{key}: ")?;
        }
        f.write_str(&self.reason)
    }
}

impl std::error::Error for Wrong {}

/// A key of the file with its value.
struct Entry<'a> {
    line: usize,
    key: String,
    value: &'a DeValue<'a>,
}

impl Entry<'_> {
    fn wrong(&self, reason: impl Into<String>) -> Wrong {
        Wrong {
            line: Some(self.line),
            key: Some(self.key.clone()),
            reason: reason.into(),
        }
    }

    fn is_not(&self, what: &str) -> Wrong {
        self.wrong(format!("this is {}, and not {what}", self.value.type_str()))
    }

    fn number(&self) -> Result<u64, Wrong> {
        let number = self.value.as_integer();
        let number = number.ok_or_else(|| self.is_not("a whole number"))?;
        u64::from_str_radix(number.as_str(), number.radix())
            .map_err(|_| self.wrong(format!("{} is no number that fits", number.as_str())))
    }

    fn text(&self) -> Result<&str, Wrong> {
        self.value.as_str().ok_or_else(|| self.is_not("a text"))
    }

    fn address(&self) -> Result<SocketAddr, Wrong> {
        let text = self.text()?;
        text.parse()
            .map_err(|_| self.wrong(format!("{text:?} is no address such as 127.0.0.1:7101")))
    }
}

/// A table of the file. What is not taken out of it is a key that nobody knows.
struct Part<'a> {
    name: &'static str,
    left: BTreeMap<String, Entry<'a>>,
}

impl<'a> Part<'a> {
    fn new(text: &str, name: &'static str, table: &'a DeTable<'a>) -> Self {
        let entry = |(key, value): (&'a Spanned<_>, &'a Spanned<DeValue<'a>>)| {
            let own = AsRef::<str>::as_ref(key.get_ref()).to_owned();
            let line = line_of(text, key.span().start);
            let key = format!("{name}{own}");
            let value = value.get_ref();
            (own, Entry { line, key, value })
        };
        let left = table.iter().map(entry).collect();
        Self { name, left }
    }

    fn may(&mut self, key: &str) -> Option<Entry<'a>> {
        self.left.remove(key)
    }

    fn must(&mut self, key: &str) -> Result<Entry<'a>, Wrong> {
        self.may(key).ok_or_else(|| Wrong {
            line: None,
            key: Some(format!("{}{key}", self.name)),
            reason: "the file has to say it, and does not".to_owned(),
        })
    }

    fn knob(&mut self, knob: Knob) -> Result<u64, Wrong> {
        let Some(entry) = self.may(knob.key) else {
            return Ok(knob.default);
        };
        knob.check(entry.number()?)
            .map_err(|refused| entry.wrong(refused.reason))
    }

    fn end(self) -> Result<(), Wrong> {
        let first = self.left.into_values().min_by_key(|entry| entry.line);
        first.map_or(Ok(()), |entry| Err(entry.wrong("nobody knows this key")))
    }
}

fn line_of(text: &str, at: usize) -> usize {
    text.as_bytes()[..at.min(text.len())]
        .iter()
        .filter(|byte| **byte == b'\n')
        .count()
        + 1
}

/// What a node's file says.
///
/// # Errors
///
/// The first thing that is wrong with it.
pub fn read(text: &str) -> Result<NodeFile, Wrong> {
    let whole = DeTable::parse(text).map_err(|error| Wrong {
        line: error.span().map(|span| line_of(text, span.start)),
        key: None,
        reason: error.message().to_owned(),
    })?;
    let mut top = Part::new(text, "", whole.get_ref());

    let part = top.must("cluster")?;
    let table = part
        .value
        .as_table()
        .ok_or_else(|| part.is_not("a table"))?;
    let mut shared = Part::new(text, "cluster.", table);
    let nodes = shared.must("nodes")?;
    let table = nodes
        .value
        .as_table()
        .ok_or_else(|| nodes.is_not("a table"))?;
    let named = Part::new(text, "cluster.nodes.", table);
    let mut addresses = Vec::new();
    for (id, entry) in &named.left {
        let id = id
            .parse()
            .map_err(|_| entry.wrong("this is no node's number"))?;
        addresses.push((ServerId(id), entry.address()?, entry));
    }
    // A node comes to a cluster that runs with a later version (ananke#43).
    // D-310
    if let Some((_, _, fourth)) = addresses.get(3) {
        return Err(fourth.wrong("a cluster has three nodes, and this version takes no fourth one"));
    }
    // With three nodes there is no choice.
    let founders = shared.may("bootstrap");
    let bootstrap = match &founders {
        None => addresses.iter().map(|(id, ..)| *id).collect(),
        Some(entry) => {
            let list = entry
                .value
                .as_array()
                .ok_or_else(|| entry.is_not("a list"))?;
            let id = |value: &Spanned<DeValue<'_>>| {
                let (line, key) = (entry.line, entry.key.clone());
                let value = value.get_ref();
                Entry { line, key, value }.number().map(ServerId)
            };
            list.iter().map(id).collect::<Result<Vec<_>, _>>()?
        }
    };
    shared.end()?;

    let id = top.must("id")?;
    let own = ServerId(id.number()?);
    let listen = top.may("listen");
    let named = addresses
        .iter()
        .find_map(|(node, addr, _)| (*node == own).then_some(*addr));
    let bound = match &listen {
        Some(entry) => entry.address()?,
        None => named.ok_or_else(|| {
            id.wrong("cluster.nodes has no address for it, and there is no listen")
        })?,
    };
    let data = PathBuf::from(top.must("data")?.text()?);
    let insecure_network = match top.may("insecure_network") {
        None => false,
        Some(entry) => entry
            .value
            .as_bool()
            .ok_or_else(|| entry.is_not("true or false"))?,
    };
    // Where the cluster has no address for the node, the others know it by the one that it listens on.
    let listens = listen.iter().map(|entry| (bound, entry, named.is_none()));
    let others = addresses
        .iter()
        .map(|(_, addr, entry)| (*addr, *entry, true));
    for (addr, entry, known) in listens.chain(others) {
        if addr.port() == 0 || known && addr.ip().to_canonical().is_unspecified() {
            return Err(entry.wrong(format!(
                "no other node can reach {addr}. It has to be the address of one machine, with its port"
            )));
        }
        if !insecure_network && !addr.ip().is_loopback() {
            return Err(entry.wrong(format!(
                "{addr} is not a local address. Nothing between the nodes is encrypted and nobody has \
                 to log in. A file that takes that says insecure_network = true"
            )));
        }
    }
    let log = match top.may("log") {
        None => Level::INFO,
        Some(entry) => match entry.text()? {
            "error" => Level::ERROR,
            "warn" => Level::WARN,
            "info" => Level::INFO,
            "debug" => Level::DEBUG,
            _ => return Err(entry.wrong("it is error, warn, info or debug")),
        },
    };

    let nodes_of = addresses.iter().map(|(id, addr, _)| (*id, *addr)).collect();
    let cluster = Cluster {
        nodes: nodes_of,
        bootstrap,
    };
    let mut settings = Settings::new(own, bound, data, cluster);
    settings.election_timeout_ms = top.knob(ELECTION_TIMEOUT_MS)?;
    settings.snapshot_threshold = top.knob(SNAPSHOT_THRESHOLD)?;
    settings.log_mib = top.knob(LOG_MIB)?;
    settings.memtable_mib = top.knob(MEMTABLE_MIB)?;
    settings.inbox_mib = top.knob(INBOX_MIB)?;
    settings.snapshot_cap = top.knob(SNAPSHOT_CAP)?;
    let file = NodeFile {
        insecure_network,
        ballast_mib: top.knob(BALLAST_MIB)?,
        min_free_mib: top.knob(MIN_FREE_MIB)?,
        disk_call_s: top.knob(DISK_CALL_S)?,
        long_step_ms: top.knob(LONG_STEP_MS)?,
        log,
        settings,
    };
    top.end()?;
    // The knobs are in their bounds by now, so what is left is about the nodes.
    file.settings.server_config().map_err(|refused| {
        let Refused { key, reason } = refused;
        let line = match key {
            "id" => Some(id.line),
            "listen" => listen.map(|entry| entry.line),
            "cluster.bootstrap" => Some(founders.map_or(nodes.line, |entry| entry.line)),
            _ => Some(nodes.line),
        };
        Wrong {
            line,
            key: Some(key.to_owned()),
            reason,
        }
    })?;
    Ok(file)
}

#[cfg(test)]
mod tests {
    use super::*;

    const SAMPLE: &str = include_str!("../node.toml");

    /// The sample with `old` replaced.
    fn with(old: &str, new: &str) -> Result<NodeFile, Wrong> {
        assert_eq!(SAMPLE.matches(old).count(), 1, "{old}");
        read(&SAMPLE.replace(old, new))
    }

    /// Each knob stands in the sample with its default, commented out, and the value that stands there is
    /// one that the file takes.
    #[test]
    fn the_sample_is_a_file_with_every_knob_at_its_default() {
        let file = read(SAMPLE).expect("a file");
        assert_eq!(file.settings.id, ServerId(1));
        let knobs = [
            ELECTION_TIMEOUT_MS,
            SNAPSHOT_THRESHOLD,
            LOG_MIB,
            MEMTABLE_MIB,
            INBOX_MIB,
            SNAPSHOT_CAP,
            BALLAST_MIB,
            MIN_FREE_MIB,
            DISK_CALL_S,
            LONG_STEP_MS,
        ];
        let mut all = SAMPLE.to_owned();
        for knob in knobs {
            let line = format!("\n#{} = {}\n", knob.key, knob.default);
            assert_eq!(SAMPLE.matches(&line).count(), 1, "{line}");
            all = all.replace(&line, &line.replace('#', ""));
        }
        for line in ["\n#insecure_network = false\n", "\n#log = \"info\"\n"] {
            assert_eq!(SAMPLE.matches(line).count(), 1, "{line}");
            all = all.replace(line, &line.replace('#', ""));
        }
        assert_eq!(read(&all).expect("a file"), file);
        // No line of the sample offers a key that this test does not name.
        let offered = SAMPLE.lines().filter(|line| {
            line.strip_prefix('#')
                .is_some_and(|rest| rest.starts_with(|c: char| c.is_ascii_lowercase()))
        });
        assert_eq!(offered.count(), knobs.len() + 3, "listen is the third");
    }

    #[test]
    fn an_error_names_the_line_and_the_key() {
        let line = |old: &str| {
            SAMPLE[..SAMPLE.find(old).expect("there")]
                .matches('\n')
                .count()
                + 1
        };
        for (old, new, key, says) in [
            (
                "id = 1\n",
                "id = 1\nelection_timeout = 5\n",
                "election_timeout",
                "nobody knows",
            ),
            (
                "#snapshot_cap = 2",
                "snapshot_cap = 65",
                "snapshot_cap",
                "between 1 and 64",
            ),
            (
                "#inbox_mib = 16",
                "inbox_mib = \"16\"",
                "inbox_mib",
                "a whole number",
            ),
            ("#log = \"info\"", "log = \"loud\"", "log", "warn"),
            (
                "2 = \"127.0.0.1:7102\"",
                "2 = \"10.0.0.2:7102\"",
                "cluster.nodes.2",
                "insecure_network",
            ),
            (
                "2 = \"127.0.0.1:7102\"",
                "2 = \"somewhere\"",
                "cluster.nodes.2",
                "no address",
            ),
            (
                "bootstrap = [1, 2, 3]",
                "bootstrap = [1, 2, 4]",
                "cluster.bootstrap",
                "node 4",
            ),
            (
                "bootstrap = [1, 2, 3]",
                "leader = 1",
                "cluster.leader",
                "nobody knows",
            ),
        ] {
            let wrong = with(old, new).expect_err(new);
            assert_eq!(wrong.key.as_deref(), Some(key), "{wrong}");
            let after = usize::from(old.ends_with('\n'));
            assert_eq!(wrong.line, Some(line(old) + after), "{wrong}");
            assert!(wrong.reason.contains(says), "{wrong}");
        }
        let missing = with("id = 1\n", "").expect_err("no id");
        assert_eq!((missing.line, missing.key.as_deref()), (None, Some("id")));
        let twice = with("id = 1\n", "id = 1\nid = 2\n").expect_err("two ids");
        assert_eq!(twice.line, Some(line("id = 1\n") + 1), "{twice}");
    }

    #[test]
    fn a_network_that_is_not_local_has_to_be_asked_for() {
        let far = SAMPLE.replace("127.0.0.1:7102", "10.0.0.2:7102");
        assert!(read(&far).is_err());
        let asked = far.replace("#insecure_network = false", "insecure_network = true");
        assert!(read(&asked).expect("a file").insecure_network);
    }

    #[test]
    fn an_address_that_nobody_can_reach_is_refused_on_any_network() {
        let open = SAMPLE.replace("#insecure_network = false", "insecure_network = true");
        let wrong = |text: String| match read(&text) {
            Err(wrong) => wrong.to_string(),
            Ok(_) => "taken".to_owned(),
        };
        for addr in [
            "0.0.0.0:7102",
            "[::]:7102",
            "[::ffff:0.0.0.0]:7102",
            "10.0.0.2:0",
        ] {
            let text = wrong(open.replace("127.0.0.1:7102", addr));
            assert!(text.contains("no other node can reach"), "{addr}: {text}");
        }
        let text = wrong(SAMPLE.replace("127.0.0.1:7102", "127.0.0.1:0"));
        assert!(text.contains("no other node can reach"), "{text}");
        let listens = "#listen = \"127.0.0.1:7101\"";
        assert!(open.contains(listens));
        // No node can find a port that the system chooses, nor a node that is known by where it listens alone.
        let text = wrong(open.replace(listens, "listen = \"0.0.0.0:0\""));
        assert!(text.contains("no other node can reach"), "{text}");
        let fourth = open.replace("id = 1\n", "id = 4\n");
        let text = wrong(fourth.replace(listens, "listen = \"0.0.0.0:7101\""));
        assert!(text.contains("no other node can reach"), "{text}");
    }

    #[test]
    fn a_node_listens_where_it_wants_and_is_known_by_its_address() {
        let on = |listen: &str| SAMPLE.replace("#listen = \"127.0.0.1:7101\"", listen);
        let text = on("listen = \"0.0.0.0:7101\"");
        let wrong = read(&text).err().map(|wrong| wrong.to_string());
        let local = "0.0.0.0:7101 is not a local address";
        assert!(wrong.is_some_and(|wrong| wrong.contains(local)), "{text}");
        let text = text.replace("#insecure_network = false", "insecure_network = true");
        let settings = read(&text).expect("a file").settings;
        let known = "127.0.0.1:7101".parse().expect("an address");
        assert_eq!(settings.listen.to_string(), "0.0.0.0:7101");
        assert_eq!(settings.address(), known);
        assert_eq!(
            settings.server_config().expect("a configuration").listen,
            known
        );
    }
}
