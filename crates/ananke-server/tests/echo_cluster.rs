//! Real-environment integration test (SPEC.md §9.3). All three shipped echo processes
//! must exchange traffic over loopback and report clean journals, even with a late peer.

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use ananke_env::real::RealClock;
use ananke_env::{Clock, Environment, FileSystem, Instant, Network, OpenOptions, RealEnv, Socket};

const OBSERVATION: Duration = Duration::from_secs(2);

/// Three addresses of this machine that were free a moment ago.
///
/// Their ports lie below those that a system gives to whoever asks for any, which begin at
/// 32768 on Linux and at 49152 on macOS. The process number says where the search begins, so
/// that two runs side by side seldom look at the same ones, and each call goes on behind the
/// last. Until a node listens somebody can still take its port.
fn free_addresses() -> Vec<String> {
    static CALLS: AtomicU32 = AtomicU32::new(0);
    RealEnv::run(|env| async move {
        for _ in 0..4_000 {
            let place = (std::process::id() + CALLS.fetch_add(1, Ordering::Relaxed)) % 4_000;
            let first = 20_000 + 3 * u16::try_from(place).unwrap();
            let mut held = Vec::new();
            for port in first..first + 3 {
                held.extend(env.net().bind(([127, 0, 0, 1], port).into()).await);
            }
            if held.len() == 3 {
                return held.iter().map(|s| s.local_addr().to_string()).collect();
            }
        }
        panic!("no three ports are free");
    })
}

/// The line in which node `index` says that it cannot listen, if it does.
fn cannot_listen(index: usize, output: &Output) -> Option<String> {
    String::from_utf8_lossy(&output.stdout)
        .lines()
        .find(|line| line.starts_with("violation: cannot listen on "))
        .map(|line| format!("node {index}: {line}"))
}

#[derive(Default)]
struct Children(Vec<Child>);

impl Children {
    /// Fails the test with what node `index` said, unless it could not listen: then its port
    /// is somebody else's, and the line that says so is given back.
    fn report_early_exit(&mut self, index: usize, reason: &str) -> String {
        let output = self
            .0
            .remove(index)
            .wait_with_output()
            .expect("collect early peer output");
        if let Some(line) = cannot_listen(index, &output) {
            return line;
        }
        panic!(
            "{reason}: node {index} ({})\n{}\n{}",
            output.status,
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

impl Drop for Children {
    fn drop(&mut self) {
        for child in &mut self.0 {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn echo_command(listen: &str, peers: &str, duration: Duration, journal: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_ananke-server"));
    command
        .args([
            "echo",
            "--listen",
            listen,
            "--peers",
            peers,
            "--duration-secs",
        ])
        .arg(duration.as_secs().to_string())
        .arg("--journal")
        .arg(journal)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command
}

fn spawn_node(index: usize, addrs: &[String], directory: &Path) -> Child {
    let peers: Vec<_> = addrs
        .iter()
        .enumerate()
        .filter(|(i, _)| *i != index)
        .map(|(_, peer)| peer.as_str())
        .collect();
    echo_command(
        &addrs[index],
        &peers.join(","),
        OBSERVATION,
        &directory.join(format!("journal-{index}")),
    )
    .arg("--startup-dir")
    .arg(directory)
    .spawn()
    .expect("spawn ananke-server")
}

/// How much of the minute is left once both early peers are ready, or the line of the one that
/// cannot listen.
fn delay_last_peer(
    directory: &Path,
    early: &[String],
    children: &mut Children,
) -> Result<Duration, String> {
    let markers: Vec<_> = early
        .iter()
        .map(|addr| PathBuf::from(format!("ready-{addr}")))
        .collect();
    let processes = &mut children.0;
    let (exited, remaining) = RealEnv::run(|env| async move {
        let deadline = env.clock().now() + Duration::from_secs(60);
        loop {
            let names = env
                .fs()
                .read_dir(directory)
                .await
                .expect("read startup directory");
            if markers.iter().all(|marker| names.contains(marker)) {
                // Start the third node after the early pair's old two-second deadline.
                env.clock()
                    .sleep(OBSERVATION + Duration::from_millis(100))
                    .await;
                break;
            }
            if processes
                .iter_mut()
                .any(|child| child.try_wait().unwrap().is_some())
            {
                break;
            }
            assert!(
                env.clock().now() < deadline,
                "early peers did not publish their progress: {names:?}"
            );
            env.clock().sleep(Duration::from_millis(20)).await;
        }
        let exited = processes
            .iter_mut()
            .position(|child| child.try_wait().unwrap().is_some());
        (exited, deadline.duration_since(env.clock().now()))
    });
    match exited {
        Some(i) => Err(children.report_early_exit(
            i,
            "an early peer used its observation window before the last peer joined",
        )),
        None => Ok(remaining),
    }
}

// A child's observation can start only after the last peer is launched. One that ends before
// `earliest` fails the test, or gives its line if it could not listen.
fn wait_for_exit(
    children: &mut Children,
    clock: RealClock,
    earliest: Instant,
    deadline: Instant,
) -> Result<(), String> {
    let early_exit = RealEnv::run(|_| async {
        loop {
            let mut exited = 0;
            for (index, child) in children.0.iter_mut().enumerate() {
                if child.try_wait().expect("poll echo child").is_some() {
                    if clock.now() < earliest {
                        return Some(index);
                    }
                    exited += 1;
                }
            }
            if exited == children.0.len() {
                return None;
            }
            assert!(clock.now() < deadline, "echo children did not exit");
            clock.sleep(Duration::from_millis(20)).await;
        }
    });
    match early_exit {
        Some(index) => Err(children.report_early_exit(
            index,
            "echo child exited before its observation window elapsed",
        )),
        None => Ok(()),
    }
}

fn count(line: &str, field: &str) -> u64 {
    line.split_whitespace()
        .find_map(|word| word.strip_prefix(field))
        .and_then(|value| value.parse().ok())
        .unwrap_or_else(|| panic!("missing {field} count in {line}"))
}

fn run_one(command: &mut Command, minimum: Duration) -> Output {
    let clock = RealEnv::run(|env| std::future::ready(*env.clock()));
    let start = clock.now();
    let mut children = Children(vec![command.spawn().expect("spawn echo")]);
    wait_for_exit(
        &mut children,
        clock,
        start + minimum,
        start + Duration::from_secs(60),
    )
    .expect("a port that was free a moment ago");
    children
        .0
        .pop()
        .unwrap()
        .wait_with_output()
        .expect("collect echo output")
}

fn check_output(i: usize, output: &Output) -> u64 {
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "node {i} failed:\n{stdout}\n{stderr}"
    );
    assert!(
        stdout.trim_end().ends_with("ok"),
        "node {i} reported a violation:\n{stdout}"
    );
    assert!(stdout.contains("unknown=0 garbage=0"), "node {i}: {stdout}");
    assert!(
        stdout.contains("journal ") && stdout.contains(" corrupt=0 "),
        "node {i} did not journal cleanly: {stdout}"
    );
    let report = stdout
        .lines()
        .find(|line| line.starts_with("echo listen="))
        .expect("final echo report");
    let pongs = count(report, "pongs=");
    assert!(
        pongs > 0 && count(&stdout, "written=") > 0,
        "node {i} made no progress: {stdout}"
    );
    pongs
}

/// What three nodes on `addrs` said, or the line of the one that could not listen.
fn run_three(addrs: &[String], directory: &Path) -> Result<Vec<Output>, String> {
    let mut children = Children::default();
    children.0.push(spawn_node(0, addrs, directory));
    children.0.push(spawn_node(1, addrs, directory));
    let remaining = delay_last_peer(directory, &addrs[..2], &mut children)?;
    let clock = RealEnv::run(|env| std::future::ready(*env.clock()));
    let start = clock.now();
    children.0.push(spawn_node(2, addrs, directory));
    wait_for_exit(&mut children, clock, start + OBSERVATION, start + remaining)?;
    let outputs: Vec<_> = children
        .0
        .drain(..)
        .map(|child| child.wait_with_output().expect("collect echo output"))
        .collect();
    // The last node can say it so late that it does not count as an early exit.
    let taken = outputs
        .iter()
        .enumerate()
        .find_map(|(i, output)| cannot_listen(i, output));
    taken.map_or(Ok(outputs), Err)
}

#[test]
fn three_processes_echo_each_other() {
    let mut again = 0;
    let outputs = loop {
        let directory = tempfile::tempdir().expect("fresh cluster directory");
        match run_three(&free_addresses(), directory.path()) {
            Ok(outputs) => break outputs,
            Err(line) if again < 3 => {
                again += 1;
                println!("{line}; starting again with three other ports, {again} of 3");
            }
            Err(line) => panic!("a port was taken at each of four starts, at last {line}"),
        }
    };
    for (i, output) in outputs.iter().enumerate() {
        let final_pongs = check_output(i, output);
        let stdout = String::from_utf8_lossy(&output.stdout);
        let release = stdout
            .lines()
            .find(|line| line.starts_with("startup pongs="))
            .expect("startup report");
        let release_pongs = count(release, "pongs=");
        assert!(
            release_pongs > 0,
            "node {i} reported zero pongs at release: {stdout}"
        );
        assert!(
            final_pongs > release_pongs,
            "node {i} served no more pongs during observation: {stdout}"
        );
    }
}

#[test]
fn echo_names_the_stale_marker_or_missing_startup_directory() {
    let directory = tempfile::tempdir().expect("fresh startup directory");
    let address = free_addresses().remove(0);
    let marker = format!("ready-{address}");
    let stale = directory.path().join(&marker);
    RealEnv::run(|env| async move {
        env.fs()
            .open(&stale, OpenOptions::new().write(true).create_new(true))
            .await
            .expect("plant a stale marker");
    });
    let missing = directory.path().join("missing");
    for startup in [directory.path(), missing.as_path()] {
        let mut command = echo_command(
            &address,
            &address,
            OBSERVATION,
            &directory.path().join("journal"),
        );
        let output = run_one(command.arg("--startup-dir").arg(startup), Duration::ZERO);
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(1), "{stdout}\n{stderr}");
        let create = format!("violation: create {}:", startup.join(&marker).display());
        let read = format!("violation: read {}:", startup.display());
        assert!(
            stdout
                .lines()
                .any(|line| line.starts_with(&create)
                    || (startup == missing && line.starts_with(&read))),
            "startup error should name its failing path: {stdout}\n{stderr}"
        );
    }
}

/// This test holds the port, as a stranger would.
#[test]
fn echo_on_a_taken_port_ends_at_once_and_says_why() {
    let directory = tempfile::tempdir().expect("fresh startup directory");
    let startup = directory.path();
    let (address, output, took) = RealEnv::run(|env| async move {
        let any = ([127, 0, 0, 1], 0).into();
        let held = env.net().bind(any).await.expect("a port to hold");
        let address = held.local_addr().to_string();
        let start = env.clock().now();
        let output = echo_command(&address, &address, OBSERVATION, &startup.join("journal"))
            .arg("--startup-dir")
            .arg(startup)
            .output()
            .expect("run echo");
        let took = env.clock().now().duration_since(start);
        drop(held);
        (address, output, took)
    });
    let stdout = String::from_utf8_lossy(&output.stdout);
    let line = format!("violation: cannot listen on {address}: Address already in use");
    assert!(
        stdout.lines().any(|said| said.starts_with(&line)),
        "the program should say that it cannot listen, and why: {stdout}"
    );
    assert_eq!(output.status.code(), Some(1), "{stdout}");
    assert!(
        took < Duration::from_secs(5),
        "the program took {took:?} to say it: {stdout}"
    );
}

#[test]
fn echo_without_a_startup_directory_serves_and_exits() {
    let directory = tempfile::tempdir().expect("fresh journal directory");
    let address = free_addresses().remove(0);
    let duration = Duration::from_secs(1);
    let output = run_one(
        &mut echo_command(&address, &address, duration, directory.path()),
        duration,
    );
    check_output(0, &output);
    assert!(
        !String::from_utf8_lossy(&output.stdout).contains("startup "),
        "ordinary echo printed a startup report"
    );
}
