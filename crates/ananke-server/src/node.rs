//! `ananke-server node`: a node with ranges as a process (D-299).
//!
//! [`run`] reads the file, takes the data directory, and runs [`ananke_shard::server::run`] on one thread
//! until it ends. A node never ends by itself, so every end has a reason: the last line of the log says it,
//! and the exit code is [`Exit`]'s.

use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Duration;

use ananke_env::{Environment, File, FileSystem, Lock, OpenOptions, RealEnv, Rng, Watch};
use ananke_env::{error_while, say, start_log, system_number};
use ananke_raft::format::{FORMAT_FILE, FORMAT_TMP};
use ananke_shard::server::{self, AnotherCluster, NoAddress};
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
    let in_file = |what: String| (Exit::File, format!("{}: {what}", path.display()));
    let file = text
        .map_err(no_watch)
        .and_then(|text| text.map_err(|error| in_file(error.to_string())))
        .and_then(|text| file::read(&text).map_err(|wrong| in_file(wrong.to_string())));
    let (exit, reason) = match file {
        Err(ended) => ended,
        Ok(file) => {
            start_log(file.log);
            let watch = watch(file.disk_call_s, file.long_step_ms);
            RealEnv::run_on_one_thread(watch, |env| node(env, file)).unwrap_or_else(no_watch)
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

/// The text of the file at `path`.
async fn read(env: RealEnv, path: PathBuf) -> io::Result<String> {
    let file = env.fs().open(&path, OpenOptions::new().read(true)).await?;
    let size = usize::try_from(file.size().await?).unwrap_or(usize::MAX);
    let bytes = file.read_at(0, size).await?;
    String::from_utf8(bytes.to_vec()).map_err(|_| io::Error::other("it is no text in UTF-8"))
}

async fn node(env: RealEnv, file: NodeFile) -> Ended {
    // Until the process ends.
    let (_lock, founds) = match take(&env, &file).await {
        Ok(taken) => taken,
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
    say(
        Level::INFO,
        &format!("node {id} starts on {listen} with the data directory {data}"),
    );
    // A disk that is not mounted, or that somebody has emptied, looks like this too, and nothing tells the two
    // apart before a node knows who it is (#43). Until then its operator has to.
    if founds {
        let text = format!(
            "there is no store in {data}, so node {id} founds a new one there. IF IT HAS RUN BEFORE, STOP IT \
             NOW: its disk is not mounted, or was emptied. Such a node votes as if it had never seen \
             anything, and writes that were done can be lost. Delete what it has just made in {data}, mount \
             its disk and start it again"
        );
        say(Level::WARN, &text);
    }
    let nodes = settings.cluster.nodes.iter();
    env.net()
        .name(nodes.map(|(id, addr)| (*addr, id.0)).collect());
    match server::run(env, config).await {
        Err(error) => (exit_of(&error), error.to_string()),
        // The server gives an error for each of its ends (D-294), so nobody is meant to read this.
        Ok(()) => (Exit::Other, "the server ended without an error".to_owned()),
    }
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
    }
    match error.kind() {
        ErrorKind::StorageFull | ErrorKind::QuotaExceeded => Exit::DiskFull,
        // The system gave it, and the server hands on no error of its connections but the one above.
        _ if system_number(error).is_some() => Exit::Disk,
        _ => Exit::Other,
    }
}

/// Takes the data directory: it is there, no other process has it, the disk has room, and the ballast is in
/// it. The rest of the directory belongs to the engine, in a directory of its own. Beside the lock it gives
/// whether there is none yet, so that this start founds a store.
async fn take(env: &RealEnv, file: &NodeFile) -> Result<(Lock, bool), Ended> {
    let data = &file.settings.data;
    let at = data.display();
    let unusable = |error: io::Error| match exit_of(&error) {
        Exit::DiskFull => (Exit::DiskFull, format!("{at}: {error}")),
        _ => (
            Exit::NoData,
            format!("the data directory {at} cannot be used: {error}"),
        ),
    };
    let held = env.fs().read_dir(data).await;
    let held = held.map_err(|error| match error.kind() {
        ErrorKind::NotFound => {
            let reason = format!(
                "the data directory {at} is not there. Is its disk mounted? For a new node make the \
                 directory by hand"
            );
            (Exit::NoData, reason)
        }
        _ => unusable(error),
    })?;
    let holds = |path: &Path| held.iter().any(|held| held.file_name() == path.file_name());
    let lock = env.fs().lock(&data.join("LOCK")).await.map_err(unusable)?;
    let Some(lock) = lock else {
        return Err((
            Exit::InUse,
            format!("another process has the data directory {at}"),
        ));
    };
    let free = env.fs().free(data).await.map_err(unusable)?;
    let least = file.min_free_mib << 20;
    if free < least {
        let reason = format!(
            "only {} MiB are free for {at}, and min_free_mib asks for {}. If there is a file named ballast \
             in it, delete that one and no other",
            free >> 20,
            file.min_free_mib
        );
        return Err((Exit::DiskFull, reason));
    }
    let engine = file.settings.engine_dir();
    let first = !holds(&engine);
    let path = data.join("ballast");
    let size = file.ballast_mib << 20;
    // Whoever has deleted it needs the room for longer than until the next start. An empty file asks for it
    // again, and so does one that was not finished.
    if !first && !holds(&path) {
        if size > 0 {
            let text = format!(
                "there is no ballast, and the node makes none again by itself. To have one, make an empty \
                 file named ballast in {at} and start the node again"
            );
            say(Level::WARN, &text);
        }
    } else {
        let made = ballast(env, &path, size, free - least).await;
        made.map_err(|error| unusable(error_while("ballast", error)))?;
    }
    // The server founds one in an empty directory too, and in one that has nothing but the format.
    let founds = first || {
        let held = env.fs().read_dir(&engine).await;
        let held = held.map_err(|error| unusable(error_while("engine", error)))?;
        let format = [FORMAT_FILE, FORMAT_TMP].map(Path::new);
        held.iter().all(|name| format.contains(&name.as_path()))
    };
    Ok((lock, founds))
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
        assert_eq!(exit_of(&io::Error::other("a hole")), Exit::Other);
        let sample = include_str!("../node.toml");
        for exit in [
            Exit::File,
            Exit::NoData,
            Exit::InUse,
            Exit::DiskFull,
            Exit::AnotherCluster,
            Exit::Address,
            Exit::Disk,
            Exit::DiskHangs,
            Exit::Other,
        ] {
            let line = format!("\n#   {}  ", exit as u8);
            assert_eq!(sample.matches(&line).count(), 1, "{exit:?}");
        }
    }
}
