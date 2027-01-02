//! `ananke-server node`: a node with ranges as a process (D-299).
//!
//! [`run`] reads the file, takes the data directory, finds out from the file `NODE` there who the node is
//! (D-306), and runs [`ananke_shard::identity::run`] on one thread until it ends. A node whose directory is
//! empty waits for an order and does nothing else. A node never ends by itself, so every end has a reason:
//! the last line of the log says it, and the exit code is [`Exit`]'s.

use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use ananke_env::{
    Clock, Environment, File, FileSystem, Lock, OpenOptions, RealEnv, Rng, TraceEvent, Watch,
};
use ananke_env::{error_while, say, start_log, system_number};
use ananke_shard::identity::file::{FILE, Read};
use ananke_shard::identity::step::{Found, NodeSays};
use ananke_shard::identity::{
    self, Began, Configured, Disk, End, Identity, Named, Standing, State, Variant, Wire,
};
use ananke_shard::server::{self, AnotherCluster, NoAddress, NoFirstState};
use bytes::Bytes;
use tracing::Level;

use crate::file::{self, DISK_CALL_S, LONG_STEP_MS, NodeFile};

/// Why a node ended, as its exit code. `node.toml` lists them for an operator.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Exit {
    /// Its file is not right, or cannot be read.
    File = 10,
    /// The data directory is not there, or cannot be used.
    NoData = 11,
    /// Another process has the data directory.
    InUse = 12,
    /// The disk is full, or nearly.
    DiskFull = 13,
    /// The store was founded with another part `[cluster]`.
    AnotherCluster = 14,
    /// What the data directory holds is not this node's store, or no whole one.
    NotItsStore = 15,
    /// Another disk has taken the place of this one.
    // D-318
    Replaced = 16,
    /// A later version has written the data directory.
    Later = 17,
    /// An order has begun on this disk that this version cannot finish.
    // D-318
    Unfinished = 18,
    /// The address cannot be used.
    Address = 20,
    /// The disk gave an error.
    Disk = 21,
    /// A call to the disk did not return in time. The watch ends the process with it.
    DiskHangs = 22,
    /// Anything else.
    Other = 23,
}

/// An end with its reason.
type Ended = (Exit, String);

/// The piece in which the ballast is written, so that no call to the disk is long.
const PIECE: u64 = 1 << 20;

/// Runs the node that the file at `path` describes, until it cannot go on.
#[must_use]
pub fn run(path: &Path) -> ExitCode {
    let watch = |disk_call_s, long_step_ms| Watch {
        disk_call: Duration::from_secs(disk_call_s),
        step: Duration::from_millis(long_step_ms),
        exit_code: i32::from(Exit::DiskHangs as u8),
    };
    // The file says how long a call may take, but not of the call that reads it.
    let first = watch(DISK_CALL_S.default, LONG_STEP_MS.default);
    let text = RealEnv::run_on_one_thread(first, |env| read(env, path.to_path_buf()));
    let file = text.map_err(no_watch).and_then(|text| by(path, text));
    let (exit, reason) = match file {
        Err(ended) => ended,
        Ok(file) => {
            start_log(file.log);
            let watch = watch(file.disk_call_s, file.long_step_ms);
            RealEnv::run_on_one_thread(watch, |env| node(env, path, file)).unwrap_or_else(no_watch)
        }
    };
    let code = exit as u8;
    say(
        Level::ERROR,
        &format!("this node ends with exit code {code}: {reason}"),
    );
    ExitCode::from(code)
}

/// A node does not run without the watch over its disk.
fn no_watch(error: io::Error) -> Ended {
    let reason = format!("the system gives no thread for the watch over the disk: {error}");
    (Exit::Other, reason)
}

/// The file at `path`, which has this `text`.
pub(crate) fn by(path: &Path, text: io::Result<String>) -> Result<NodeFile, Ended> {
    let wrong = |what: String| (Exit::File, format!("{}: {what}", path.display()));
    let text = text.map_err(|error| wrong(error.to_string()))?;
    file::read(&text).map_err(|error| wrong(error.to_string()))
}

/// The text of the file at `path`.
pub(crate) async fn read(env: RealEnv, path: PathBuf) -> io::Result<String> {
    let file = env.fs().open(&path, OpenOptions::new().read(true)).await?;
    let size = usize::try_from(file.size().await?).unwrap_or(usize::MAX);
    let bytes = file.read_at(0, size).await?;
    String::from_utf8(bytes.to_vec()).map_err(|_| io::Error::other("it is no text in UTF-8"))
}

async fn node(env: RealEnv, path: &Path, file: NodeFile) -> Ended {
    // Until the process ends.
    let _lock = match take(&env, &file).await {
        Ok(lock) => lock,
        Err(ended) => return ended,
    };
    let settings = &file.settings;
    let config = match settings.server_config() {
        Ok(config) => config,
        Err(refused) => return (Exit::File, refused.to_string()),
    };
    if file.insecure_network {
        let text = "insecure_network is on: whoever reaches this node's address can read, write and \
                    remove everything, and nothing on the way is encrypted";
        say(Level::WARN, text);
    }
    let (id, listen, data) = (settings.id.0, settings.listen, settings.data.display());
    let address = settings.address();
    let known = match address == listen {
        true => String::new(),
        false => format!(" (the others reach it at {address})"),
    };
    say(
        Level::INFO,
        &format!("node {id} starts on {listen}{known} with the data directory {data}"),
    );
    let nodes = settings.cluster.nodes.iter();
    env.net()
        .name(nodes.map(|(id, addr)| (*addr, id.0)).collect());

    let founding = server::founding(&config);
    let blank = Wire::<RealEnv>::blank(id, founding);
    let who = match Identity::new(&config, blank, Variant::Correct) {
        Ok(who) => who,
        Err(refused) => return (Exit::File, refused.to_string()),
    };
    let is = Configured {
        node: id,
        founding,
        three: who.three,
    };
    // One socket for the whole run: the node hears its operator and the others there while it waits, and its
    // server goes on with it.
    let sock = match env.net().bind_known(listen, address).await {
        Ok(sock) => Named::node(env.clone(), sock, who.clone()),
        Err(error) => {
            let error = NoAddress::at(listen, error);
            return (exit_of(&error), error.to_string());
        }
    };
    let first = who.first_state(&config);
    let disk = Disk::new(env.clone(), config.engine.clone(), first, Variant::Correct);
    let random = u32::try_from(env.rng().below(1 << 32)).unwrap_or_default();
    let mut state = State::new(is, random, Variant::Correct);
    // Its start reads this once more, and an error comes back there.
    let found = disk.look().await;
    let disk = disk.telling(waiting(&env, path, &file, is, stands(&found).cloned()));
    let mut wire = Wire::new(env.clone(), &sock, who);
    let node = match (
        disk.begin_at(&mut state, &mut wire).await,
        state.node().cloned(),
    ) {
        (Began::Ends(why), _) => return ended(&why, path, &file, stands(&found)),
        (Began::Runs(Some(_)), Some(node)) => node,
        // Only a rule that a test leaves out does this.
        (Began::Runs(_), _) => return (Exit::Other, "a node without a name is to run".to_owned()),
    };
    let was_member = stands(&found).is_some_and(|node| node.standing == Standing::Member);
    if !was_member {
        let cluster = node.cluster;
        say(
            Level::INFO,
            &format!("node {id} is a member of cluster {cluster} from now on"),
        );
    }
    if let Err(ended) = weigh(&env, &file, !was_member).await {
        return ended;
    }
    match identity::run(env, config, node, Variant::Correct, Some(sock)).await {
        // D-311, D-318: `NODE` could not be written while the server ran, or another disk has this one's place.
        Err(error) => match error.get_ref().and_then(|why| why.downcast_ref()) {
            Some(why) => ended(why, path, &file, None),
            None => (exit_of(&error), error.to_string()),
        },
        // The server gives an error for each of its ends (D-294), so nobody is meant to read this.
        Ok(()) => (Exit::Other, "the server ended without an error".to_owned()),
    }
}

/// What `NODE` says in a directory where a look has `found` this.
fn stands(found: &Found) -> Option<&identity::NodeFile> {
    match found {
        Found::There {
            node: NodeSays::Read(Read::Whole(node)),
            ..
        } => Some(node),
        _ => None,
    }
}

/// Says in words what the node waits for, each time that this is something new, and each minute.
fn waiting(
    env: &RealEnv,
    path: &Path,
    file: &NodeFile,
    is: Configured,
    found: Option<identity::NodeFile>,
) -> impl Fn(&TraceEvent) + Send + Sync + 'static {
    let (clock, path, file) = (*env.clock(), path.to_path_buf(), file.clone());
    let last = Mutex::new(None);
    move |event| {
        let Some((level, text)) = waits(event, &path, &file, is, found.as_ref()) else {
            return;
        };
        let mut last = last.lock().unwrap_or_else(PoisonError::into_inner);
        let now = clock.now();
        // A founding has several steps, and at each of them it can wait for the same nodes.
        let new = last
            .as_ref()
            .is_none_or(|(said, at)| *said != text || now >= *at + Duration::from_secs(30));
        if new {
            say(level, &text);
            *last = Some((text, now));
        }
    }
}

/// The words for a node that waits, from what the trace says of it, and `NODE` at its start (`found`). Where
/// nothing goes on before a person has done something, they are a warning. As in [`ended`], none of them
/// says to delete or to empty anything.
// D-310
fn waits(
    event: &TraceEvent,
    path: &Path,
    file: &NodeFile,
    is: Configured,
    found: Option<&identity::NodeFile>,
) -> Option<(Level, String)> {
    let TraceEvent::NodeWaits {
        node,
        first,
        one,
        other,
        cluster,
    } = *event
    else {
        return None;
    };
    let (at, path) = (file.settings.data.display(), path.display());
    let init = if node == first {
        format!("type here: ananke-server init --config {path}")
    } else {
        format!(
            "type at node {first}: ananke-server init --config FILE, where FILE is the file of node {first}"
        )
    };
    let another = found.filter(|found| {
        found.cluster == cluster && (found.node, found.founding) != (is.node, is.founding)
    });
    if let Some(found) = another {
        let text = format!(
            "{path} is the file of node {node} in a cluster that nodes {} found, and {at}/{FILE} says node {} \
             of one that nodes {} found. So this node waits, and touches nothing there. If the file is \
             wrong, or data names the directory of another node, set that right and start the node again. \
             Once the files of all three are right, {init}",
            list(is.three),
            found.node,
            list(found.peers.keys().copied()),
        );
        return Some((Level::WARN, text));
    }
    if cluster == 0 && one == first {
        let text = format!(
            "there is no data in {at}, so node {node} waits and does nothing else. If it had data before, its \
             disk is not mounted: stop the node and look. If its disk is lost for good, this one takes its \
             place once you type here: ananke-server replace {node} --config {path}. Only three nodes that have \
             never had data are founded as a cluster: start them, and {init}"
        );
        return Some((Level::WARN, text));
    }
    let does = match cluster {
        0 => "has the order to found a cluster".to_owned(),
        cluster if node == first => format!("founds cluster {cluster}"),
        cluster => format!("joins cluster {cluster}"),
    };
    let whom = both(one, other).map_or(String::new(), |whom| {
        format!(" and waits for an answer of {whom}")
    });
    let text = format!(
        "node {node} {does}{whom}. It goes on by itself then: see that each of the three nodes runs"
    );
    Some((Level::INFO, text))
}

/// One node or two in words, and nothing where both are 0.
pub(crate) fn both(one: u64, other: u64) -> Option<String> {
    match (one, other) {
        (0, 0) => None,
        (one, 0) | (0, one) => Some(format!("node {one}")),
        (one, other) => Some(format!("nodes {one} and {other}")),
    }
}

fn list(ids: impl IntoIterator<Item = u64>) -> String {
    let ids: Vec<String> = ids.into_iter().map(|id| id.to_string()).collect();
    ids.join(", ")
}

/// The exit code and the words for the end of a start that `why` has ended, where `NODE` said `node`: what
/// was found and where, that nothing was touched, and what a person does next.
///
/// No text here says to delete or to empty anything. What stands there can be the only copy of something,
/// and whoever has learned to do it once does it to the disk of a member.
// D-310
fn ended(why: &End, path: &Path, file: &NodeFile, node: Option<&identity::NodeFile>) -> Ended {
    let (id, at) = (file.settings.id.0, file.settings.data.display());
    let engine = file.settings.engine_dir();
    let engine = engine.display();
    let kept = "Nothing there was touched";
    // D-324
    let lost = format!(
        "If it is lost for good, keep what is there and give this node a new disk: mount one in its place, or let \
         data name a new directory. Start the node, and type here: ananke-server replace {id} --config {}",
        path.display()
    );
    match why {
        End::NoDirectory => (Exit::NoData, no_directory(file)),
        End::Locked => (Exit::InUse, in_use(file)),
        End::AnotherDisk => (
            Exit::NoData,
            format!(
                "{at} does not hold any more what this node saw there: a disk was mounted there or taken \
                 away. {kept} since. See that the node's own disk is mounted, and start it again"
            ),
        ),
        End::NoRoom(error) => (
            Exit::DiskFull,
            format!(
                "the disk of {at} has no room: {error}. Make room on it and start the node again. The file \
                 named ballast in it is there for that, and no other"
            ),
        ),
        End::AnotherFounding => {
            let ours = file.settings.cluster.bootstrap.iter().map(|id| id.0);
            let theirs = node.map(|node| list(node.peers.keys().copied()));
            (
                Exit::AnotherCluster,
                format!(
                    "{at}/{FILE} was founded with another part [cluster]: there nodes {} found the cluster, \
                     and nodes {} in this file. {kept}. Either [cluster] is not that of this node's \
                     cluster, or data names the directory of another one. Set right which it is, and start \
                     the node again",
                    theirs.unwrap_or_default(),
                    list(ours),
                ),
            )
        }
        End::NoName => (
            Exit::NotItsStore,
            format!(
                "there is an engine in {at} and no file {FILE} beside it, so nothing says whose store it \
                 is. {kept}. If a version made it that wrote no {FILE}, start that version. Else see whose \
                 disk is mounted there, and mount this node's own. {lost}"
            ),
        ),
        End::Damaged => (
            Exit::NotItsStore,
            format!(
                "{at}/{FILE} is damaged in both its copies, so nothing says whose store it is. {kept}. See \
                 whether this node's own disk is mounted there, and whether the disk is sound. {lost}"
            ),
        ),
        End::AnotherEngine => (
            Exit::NotItsStore,
            format!(
                "the engine {engine} is not the one of {at}/{FILE}: it belongs to another store. {kept}. \
                 See which disk or directory was put in its place, put back this node's own, and start it \
                 again. {lost}"
            ),
        ),
        End::CannotRestore => (
            Exit::NotItsStore,
            format!(
                "{at}/{FILE} says that somebody has begun to restore this node, and this version cannot \
                 restore a store. {kept}. Start the version that has begun it"
            ),
        ),
        End::CannotFinish(order, of) => (
            Exit::Unfinished,
            format!(
                "{at}/{FILE} says that a `{}` of node {of} has begun here, and this version cannot finish one. \
                 {kept}. Which version can is not known to this one: start the one that has begun it",
                order.as_str(),
            ),
        ),
        End::Replaced(count) => (
            Exit::Replaced,
            format!(
                "another disk has taken the place of this one as node {id} (count {count}). This disk holds \
                 nothing the cluster needs. Do not start it again. Its data directory is {at}"
            ),
        ),
        End::AnotherNode(other) => (
            Exit::NotItsStore,
            format!(
                "{at} is the data directory of node {other}, and this file is the one of node {id}. {kept}. \
                 Let data name the directory of node {id}, or mount its disk there, and start it again"
            ),
        ),
        End::EngineGone => (
            Exit::NotItsStore,
            format!(
                "{at}/{FILE} says that node {id} has a store, and there is no engine of it in {engine}. \
                 {kept}. Is there a disk of its own to be mounted? Then mount it and start the node again. \
                 {lost}"
            ),
        ),
        End::Later(form) => (
            Exit::Later,
            format!(
                "a later version has written {at}, in form {form}, and this one cannot read it. {kept}, and \
                 the disk is healthy. Start the newer version"
            ),
        ),
        End::Disk(error) => (Exit::Disk, format!("{at} cannot be used: {error}")),
    }
}

/// The words where there is no data directory.
fn no_directory(file: &NodeFile) -> String {
    format!(
        "the data directory {} is not there. Is its disk mounted? For a new node make the directory by hand",
        file.settings.data.display()
    )
}

/// The words where another process has the data directory.
fn in_use(file: &NodeFile) -> String {
    let at = file.settings.data.display();
    format!("another process has the data directory {at}. Two nodes never share one")
}

/// The exit code for an error that ended the server.
fn exit_of(error: &io::Error) -> Exit {
    if let Some(inner) = error.get_ref() {
        if inner.is::<AnotherCluster>() {
            return Exit::AnotherCluster;
        }
        if inner.is::<NoAddress>() {
            return Exit::Address;
        }
        // As a store whose engine is gone.
        if inner.is::<NoFirstState>() {
            return Exit::NotItsStore;
        }
    }
    match error.kind() {
        ErrorKind::StorageFull | ErrorKind::QuotaExceeded => Exit::DiskFull,
        // The system gave it, and the server hands on no error of its connections but the one above.
        _ if system_number(error).is_some() => Exit::Disk,
        _ => Exit::Other,
    }
}

/// What the system says of the data directory or of a file in it, as an end.
fn unusable(file: &NodeFile, error: &io::Error) -> Ended {
    let at = file.settings.data.display();
    match exit_of(error) {
        Exit::DiskFull => (Exit::DiskFull, format!("{at}: {error}")),
        _ => (
            Exit::NoData,
            format!("the data directory {at} cannot be used: {error}"),
        ),
    }
}

/// Takes the data directory: it is there, no other process has it, and the disk has room. What it holds is
/// not looked at yet. The lock is all that this writes.
async fn take(env: &RealEnv, file: &NodeFile) -> Result<Lock, Ended> {
    let data = &file.settings.data;
    let held = env.fs().read_dir(data).await;
    held.map_err(|error| match error.kind() {
        ErrorKind::NotFound => (Exit::NoData, no_directory(file)),
        _ => unusable(file, &error),
    })?;
    let lock = env.fs().lock(&data.join("LOCK")).await;
    let Some(lock) = lock.map_err(|error| unusable(file, &error))? else {
        return Err((Exit::InUse, in_use(file)));
    };
    let free = env.fs().free(data).await;
    let free = free.map_err(|error| unusable(file, &error))?;
    if free < file.min_free_mib << 20 {
        let reason = format!(
            "only {} MiB are free for {}, and min_free_mib asks for {}. If there is a file named ballast \
             in it, delete that one and no other",
            free >> 20,
            data.display(),
            file.min_free_mib
        );
        return Err((Exit::DiskFull, reason));
    }
    Ok(lock)
}

/// Sees to the ballast of a member. `new` says that this process has made the node one, and only then is
/// there a ballast without anybody asking for it.
///
/// Whoever has deleted it needs the room for longer than until the next start. An empty file asks for it
/// again, and so does one that was not finished. A node that was cut off between `NODE` and the ballast has
/// none either, and hears the same.
// D-310
async fn weigh(env: &RealEnv, file: &NodeFile, new: bool) -> Result<(), Ended> {
    let data = &file.settings.data;
    let made = async {
        let held = env.fs().read_dir(data).await?;
        let there = held.iter().any(|name| name.ends_with("ballast"));
        let size = file.ballast_mib << 20;
        if new || there {
            let room = env.fs().free(data).await?;
            let room = room.saturating_sub(file.min_free_mib << 20);
            let made = ballast(env, &data.join("ballast"), size, room).await;
            return made.map_err(|error| error_while("ballast", error));
        }
        if size > 0 {
            let text = format!(
                "there is no ballast, and the node makes none again by itself. To have one, make an empty \
                 file named ballast in {} and start the node again",
                data.display()
            );
            say(Level::WARN, &text);
        }
        Ok(())
    };
    made.await.map_err(|error| unusable(file, &error))
}

/// Makes the ballast at `path` `size` bytes long, if `room` is enough for what is missing of it. Else the
/// node goes on with what is there.
///
/// Its bytes are random, since a file system may keep a file of zeros in no room at all.
async fn ballast(env: &RealEnv, path: &Path, size: u64, room: u64) -> io::Result<()> {
    if size == 0 {
        return Ok(());
    }
    let options = OpenOptions::new().write(true).create(true);
    let file = env.fs().open(path, options).await?;
    let mut held = file.size().await?;
    if size.saturating_sub(held) > room {
        let mib = size >> 20;
        let text = format!("there is no room for a ballast of {mib} MiB beside min_free_mib");
        say(Level::WARN, &text);
        return Ok(());
    }
    if held >= size {
        return Ok(());
    }
    let mut piece = vec![0; usize::try_from(PIECE).expect("a MiB fits")];
    env.rng().fill_bytes(&mut piece);
    let piece = Bytes::from(piece);
    while held < size {
        let next = PIECE.min(size - held);
        let bytes = piece.slice(..usize::try_from(next).expect("a piece"));
        file.write_at(held, bytes).await?;
        file.sync().await?;
        held += next;
    }
    env.fs().sync_dir(path.parent().unwrap_or(path)).await
}

/// What stands on a disk can be the only copy, so no text for a person says to take anything away.
#[cfg(test)]
pub(crate) fn tells_nobody_to_delete(says: &str) {
    for word in ["delete", "remove", "empty", "erase", "wipe"] {
        assert!(!says.to_lowercase().contains(word), "{says}");
    }
}

/// Whoever has had a cluster has its data on a disk somewhere. So a text that names `init` says first that a disk may
/// not be mounted, and then that `init` is for nodes that have never had data.
// D-324
#[cfg(test)]
pub(crate) fn names_init_last(says: &str) {
    let Some(init) = says.find("ananke-server init") else {
        return;
    };
    let (look, never) = (says.find("mounted: stop"), says.find("never had data"));
    let last = look.is_some() && look < never && never < Some(init);
    assert!(last, "it sends somebody to found a second cluster: {says}");
}

#[cfg(test)]
mod tests {
    use ananke_env::copy_of;

    use super::*;

    #[test]
    fn an_error_of_the_server_has_the_exit_code_that_the_sample_gives_it() {
        let another = io::Error::new(ErrorKind::InvalidInput, AnotherCluster);
        assert_eq!(exit_of(&ErrorKind::StorageFull.into()), Exit::DiskFull);
        // 5 is EIO.
        let disk = io::Error::from_raw_os_error(5);
        assert_eq!(exit_of(&disk), Exit::Disk);
        assert_eq!(exit_of(&copy_of(&disk)), Exit::Disk);
        // As the start of a store hands it on.
        let told = error_while("reading the store's format", disk);
        let text = "reading the store's format: Input/output error (os error 5)";
        for error in [copy_of(&told), told] {
            assert_eq!(exit_of(&error), Exit::Disk);
            assert_eq!(error.to_string(), text);
        }
        assert_eq!(exit_of(&another), Exit::AnotherCluster);
        let emptied = io::Error::new(ErrorKind::InvalidData, NoFirstState);
        assert_eq!(exit_of(&emptied), Exit::NotItsStore);
        assert_eq!(exit_of(&io::Error::other("a hole")), Exit::Other);
        let sample = include_str!("../node.toml");
        for exit in [
            Exit::File,
            Exit::NoData,
            Exit::InUse,
            Exit::DiskFull,
            Exit::AnotherCluster,
            Exit::NotItsStore,
            Exit::Replaced,
            Exit::Later,
            Exit::Unfinished,
            Exit::Address,
            Exit::Disk,
            Exit::DiskHangs,
            Exit::Other,
        ] {
            let line = format!("\n#   {}  ", exit as u8);
            assert_eq!(sample.matches(&line).count(), 1, "{exit:?}");
        }
    }

    /// The words of a node that waits: on a blank disk the command, also at a node that does not take it,
    /// where its disk is another one's what each of the two says, and else for whom it waits.
    #[test]
    fn a_node_that_waits_says_what_a_person_does_next_or_for_whom_it_waits() {
        let text = "id = 1\ndata = \"/disk/ananke\"\n[cluster.nodes]\n1 = \"127.0.0.1:1\"\n\
                    2 = \"127.0.0.1:2\"\n3 = \"127.0.0.1:3\"\n";
        let file = file::read(text).expect("a file");
        let is = Configured {
            node: 1,
            founding: 7,
            three: [1, 2, 3],
        };
        let mut other = Wire::<RealEnv>::blank(2, 7);
        other.cluster = 9;
        let here = "type here: ananke-server init --config /etc/node.toml";
        let there = "type at node 1: ananke-server init --config FILE";
        let lost = "type here: ananke-server replace 1 --config /etc/node.toml";
        let its = "type here: ananke-server replace 2 --config /etc/node.toml";
        for (node, one, two, cluster, found, warns, says) in [
            (1, 1, 0, 0, None, true, ["not mounted: stop the node", here]),
            (1, 1, 0, 0, None, true, ["lost for good", lost]),
            (2, 1, 0, 0, None, true, ["no data in /disk/ananke", there]),
            (2, 1, 0, 0, None, true, ["lost for good", its]),
            (
                1,
                2,
                3,
                0,
                None,
                false,
                ["has the order", "of nodes 2 and 3."],
            ),
            (1, 3, 0, 9, None, false, ["founds cluster 9", "of node 3."]),
            (2, 1, 0, 9, None, false, ["joins cluster 9", "of node 1."]),
            (
                1,
                2,
                3,
                9,
                Some(&other),
                true,
                ["file of node 1", "NODE says node 2"],
            ),
            (1, 2, 3, 9, Some(&other), true, ["files of all three", here]),
            (
                1,
                2,
                3,
                8,
                Some(&other),
                false,
                ["founds cluster 8", "of nodes 2"],
            ),
        ] {
            let event = TraceEvent::NodeWaits {
                node,
                first: 1,
                one,
                other: two,
                cluster,
            };
            let said = waits(&event, Path::new("/etc/node.toml"), &file, is, found);
            let (level, said) = said.expect("words");
            assert_eq!(level == Level::WARN, warns, "{said}");
            for word in says {
                assert!(said.contains(word), "{word}: {said}");
            }
            tells_nobody_to_delete(&said);
            // Where the disk is another one's, the text sends nobody to `init` before that is set right.
            if found.is_none() {
                names_init_last(&said);
            }
        }
    }

    /// Each end of a start has the exit code of its row, and its words name the data directory. None says to
    /// delete or to empty something: what stands there can be the only copy.
    #[test]
    fn an_end_of_a_start_has_its_code_and_tells_nobody_to_delete_anything() {
        let text = "id = 3\ndata = \"/disk/ananke\"\n[cluster.nodes]\n1 = \"127.0.0.1:1\"\n\
                    2 = \"127.0.0.1:2\"\n3 = \"127.0.0.1:3\"\n";
        let file = file::read(text).expect("a file");
        let error = || "an error".to_owned();
        let path = Path::new("/etc/node-3.toml");
        let back = "type here: ananke-server replace 3 --config /etc/node-3.toml";
        for (why, code) in [
            (End::NoDirectory, 11),
            (End::AnotherDisk, 11),
            (End::Locked, 12),
            (End::NoRoom(error()), 13),
            (End::AnotherFounding, 14),
            (End::NoName, 15),
            (End::Damaged, 15),
            (End::AnotherEngine, 15),
            (End::CannotRestore, 15),
            (End::AnotherNode(2), 15),
            (End::EngineGone, 15),
            (End::Replaced(2), 16),
            (End::Later(2), 17),
            (End::CannotFinish(identity::Order::Add, 3), 18),
            (End::Disk(error()), 21),
        ] {
            let (exit, says) = ended(&why, path, &file, None);
            // D-324: where the disk itself may be lost, the way back stands there whole.
            let lost = matches!(
                why,
                End::NoName | End::Damaged | End::AnotherEngine | End::EngineGone
            );
            let back = says.contains("keep what is there") && says.ends_with(back);
            assert_eq!(back, lost, "{why:?}: {says}");
            assert_eq!(exit as u8, code, "{why:?}: {says}");
            assert!(says.contains("/disk/ananke"), "{why:?}: {says}");
            tells_nobody_to_delete(&says);
        }
        // D-318
        let (_, says) = ended(&End::Replaced(2), path, &file, None);
        let words = "another disk has taken the place of this one as node 3 (count 2). This disk holds nothing \
                     the cluster needs. Do not start it again";
        assert!(says.starts_with(words), "{says}");
        // The disk of node 2 with the file of node 3.
        let (_, says) = ended(
            &End::CannotFinish(identity::Order::Add, 2),
            path,
            &file,
            None,
        );
        assert!(says.contains("`add` of node 2 has begun"), "{says}");
        assert!(says.contains("not known to this one"), "{says}");
    }
}
