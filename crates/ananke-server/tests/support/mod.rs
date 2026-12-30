//! What the tests share that run the built program as a process (D-299, D-302).

use std::io::Read;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use ananke_env::{
    Clock, Either, Environment, File, FileSystem, Lock, Network, OpenOptions, RealEnv, Socket, race,
};
use ananke_raft::apply::Command as Asked;
use ananke_raft::client::{Reply, Request};
use ananke_shard::RangeId;
use ananke_shard::client::{RangedRequest, RangedResponse};
use ananke_shard::identity::Named;
use bytes::Bytes;

/// The range that has every key of a user, until somebody splits it.
pub const KEYS: RangeId = RangeId(2);

/// The node traces it once at each start. By then it listens, and its store has been compared with its file.
pub const OPENED: &str = "RangesRestated";

/// The node says it at its start and each minute while its directory is empty.
pub const WAITS: &str = "found: \"blank\", does: \"waits\"";

/// A process of the program. It is killed when this is dropped, also where a test fails: one that is left
/// over keeps the output of the tests open, and whoever reads that waits for good.
pub struct Running(pub Child);

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Starts a node with the file `node.toml` in `dir`. What it says is added to the file `log` there.
pub fn start(dir: &Path) -> Running {
    let log = "exec \"$0\" node --config \"$1\" 2>> \"$2\"";
    let child = Command::new("sh")
        .args(["-c", log, env!("CARGO_BIN_EXE_ananke-server")])
        .args([dir.join("node.toml"), dir.join("log")])
        .stdin(Stdio::null())
        .spawn();
    Running(child.expect("started"))
}

/// Three addresses of this machine that no other run of these tests has while the lock is held.
///
/// Their ports lie below those that a system gives to whoever asks for any, which begin at 32768 on Linux
/// and at 49152 on macOS. From among those, the port of a node that was killed could go to somebody else
/// before the node is back.
pub fn addresses() -> (Vec<SocketAddr>, Lock) {
    let dir = std::env::temp_dir();
    RealEnv::run(|env| async move {
        for first in (13_000..19_000).step_by(3) {
            // The file of another user cannot be opened, and then the ports are his.
            let file = dir.join(format!("ananke-test-ports-{first}"));
            let Ok(Some(lock)) = env.fs().lock(&file).await else {
                continue;
            };
            let mut held = Vec::new();
            for port in first..first + 3 {
                held.extend(env.net().bind(([127, 0, 0, 1], port).into()).await);
            }
            if held.len() == 3 {
                return (held.iter().map(Socket::local_addr).collect(), lock);
            }
        }
        panic!("no three ports are free");
    })
}

/// Asks `done` until it says yes. A minute is far more than any of it takes. `done` can run an environment
/// of its own, so it is not asked inside of one.
pub fn wait(what: &str, done: impl FnMut() -> bool) {
    assert!(within_a_minute(done), "{what}: not within a minute");
}

fn within_a_minute(mut done: impl FnMut() -> bool) -> bool {
    let clock = RealEnv::run(|env| std::future::ready(*env.clock()));
    let end = clock.now() + Duration::from_secs(60);
    while !done() {
        if clock.now() >= end {
            return false;
        }
        RealEnv::run(|env| async move { env.clock().sleep(Duration::from_millis(5)).await });
    }
    true
}

/// The exit code of `child`, which is `who` and has to end. Where it does not, its last words are told.
pub fn end_of(who: &str, child: &mut Running) -> Option<i32> {
    let mut code = None;
    let ended = within_a_minute(|| {
        code = child.0.try_wait().expect("a child");
        code.is_some()
    });
    if !ended {
        child.0.kill().expect("killed");
        let mut said = String::new();
        if let Some(errors) = child.0.stderr.as_mut() {
            errors.read_to_string(&mut said).expect("a text");
        }
        let last: Vec<&str> = said.lines().rev().take(5).collect();
        panic!(
            "the end of {who}: not within a minute. Its last words, the newest first: {last:#?}"
        );
    }
    code.and_then(|code| code.code())
}

/// Runs `line` in a shell, where the program is `$0` and `$1` the node's file in `dir`: its exit code and what
/// it said. It has to end.
pub fn runs(dir: &Path, line: &str) -> (Option<i32>, String) {
    let child = Command::new("sh")
        .args(["-c", line, env!("CARGO_BIN_EXE_ananke-server")])
        .arg(dir.join("node.toml"))
        .stdin(Stdio::null())
        .stderr(Stdio::piped())
        .spawn();
    let mut child = Running(child.expect("started"));
    let code = end_of("the node", &mut child);
    let mut said = String::new();
    let errors = child.0.stderr.as_mut().expect("a pipe");
    errors.read_to_string(&mut said).expect("a text");
    (code, said)
}

/// Types `ananke-server init` with the file `node.toml` in `dir` and `more`. Gives its exit code and all that
/// it has said.
pub fn typed(dir: &Path, more: &[&str]) -> (Option<i32>, String) {
    heard(types(dir, more))
}

/// [`typed`] up to the start of the command.
pub fn types(dir: &Path, more: &[&str]) -> Running {
    let child = Command::new(env!("CARGO_BIN_EXE_ananke-server"))
        .args(["init", "--config"])
        .arg(dir.join("node.toml"))
        .args(more)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn();
    Running(child.expect("started"))
}

/// The rest of [`typed`]: the exit code of the command and all that it has said.
pub fn heard(mut child: Running) -> (Option<i32>, String) {
    let code = end_of("init", &mut child);
    let mut said = String::new();
    let answers = child.0.stdout.as_mut().expect("a pipe");
    answers.read_to_string(&mut said).expect("a text");
    let errors = child.0.stderr.as_mut().expect("a pipe");
    errors.read_to_string(&mut said).expect("a text");
    (code, said)
}

/// What the node at `to` answers to `command` for `range`, if it does within ten seconds.
pub fn ask(to: SocketAddr, range: RangeId, command: Asked) -> Option<Reply> {
    RealEnv::run(|env| async move {
        let any = "127.0.0.1:0".parse().expect("an address");
        let sock = env.net().bind(any).await.expect("a socket");
        // A node that knows who it is hears nobody without the head.
        let sock = Named::client(env.clone(), sock);
        let request = Request {
            client: 9,
            seq: 1,
            command,
        };
        let request = RangedRequest {
            range,
            generation: 1,
            request,
        };
        sock.send(to, request.encode()).await.expect("sent");
        let until = env.clock().now() + Duration::from_secs(10);
        let answer = pin!(sock.recv());
        match race(&env, answer, pin!(env.clock().sleep_until(until))).await {
            Either::Left(Ok((_, bytes))) => {
                let answer = RangedResponse::decode(bytes).expect("an answer");
                Some(answer.response.reply)
            }
            _ => None,
        }
    })
}

pub fn write(path: &Path, text: String) {
    RealEnv::run(|env| async move {
        let options = OpenOptions::new().write(true).create(true).truncate(true);
        let file = env.fs().open(path, options).await?;
        file.write_at(0, Bytes::from(text)).await
    })
    .expect("written");
}

/// The text of the file at `path`, and an empty one where it is missing.
pub fn read(path: &Path) -> String {
    RealEnv::run(|env| async move {
        let Ok(file) = env.fs().open(path, OpenOptions::new().read(true)).await else {
            return String::new();
        };
        let size = usize::try_from(file.size().await.expect("a size")).expect("small");
        let bytes = file.read_at(0, size).await.expect("read");
        String::from_utf8_lossy(&bytes).into_owned()
    })
}

/// Everything in the directory `dir` but the lock, with its bytes.
pub fn holds(dir: &Path) -> Vec<(PathBuf, Option<Bytes>)> {
    let mut left = vec![dir.to_path_buf()];
    let mut held = Vec::new();
    RealEnv::run(|env| async move {
        while let Some(path) = left.pop() {
            if let Ok(names) = env.fs().read_dir(&path).await {
                left.extend(names.iter().map(|name| path.join(name)));
                held.push((path, None));
            } else if !path.ends_with("LOCK") {
                let file = env.fs().open(&path, OpenOptions::new().read(true)).await?;
                let size = usize::try_from(file.size().await?).expect("small");
                held.push((path, Some(file.read_at(0, size).await?)));
            }
        }
        held.sort();
        Ok::<_, std::io::Error>(held)
    })
    .expect("read")
}

/// Moves `from` to `to`, and makes an empty directory in its place if `empty`: a disk that is not mounted
/// any more.
pub fn moves(from: &Path, to: &Path, empty: bool) {
    RealEnv::run(|env| async move {
        env.fs().rename(from, to).await?;
        match empty {
            true => env.fs().create_dir_all(from).await,
            false => Ok(()),
        }
    })
    .expect("moved away");
}
