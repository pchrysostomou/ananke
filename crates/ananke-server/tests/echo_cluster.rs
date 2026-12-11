//! Real-environment integration test (SPEC.md §9.3). All three shipped echo processes
//! must exchange traffic over loopback and report clean journals, even with a late peer.

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::time::Duration;

use ananke_env::real::RealClock;
use ananke_env::{Clock, Environment, FileSystem, Instant, RealEnv};

const OBSERVATION: Duration = Duration::from_secs(2);

#[derive(Default)]
struct Children(Vec<Child>);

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

fn delay_last_peer(directory: &Path, early: &[String], children: &mut Children) -> Duration {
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
    if let Some(i) = exited {
        let output = children
            .0
            .remove(i)
            .wait_with_output()
            .expect("collect early peer output");
        panic!(
            "an early peer used its observation window before the last peer joined: node {i} ({})\n{}\n{}",
            output.status,
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }
    remaining
}

// A child's observation can start only after the last peer is launched.
fn wait_for_exit(children: &mut Children, clock: RealClock, earliest: Instant, deadline: Instant) {
    RealEnv::run(|_| async {
        loop {
            let exited = children
                .0
                .iter_mut()
                .map(|child| child.try_wait().expect("poll echo child"))
                .filter(Option::is_some)
                .count();
            if exited > 0 {
                assert!(
                    clock.now() >= earliest,
                    "echo child exited before its observation window elapsed"
                );
            }
            if exited == children.0.len() {
                break;
            }
            assert!(clock.now() < deadline, "echo children did not exit");
            clock.sleep(Duration::from_millis(20)).await;
        }
    });
}

fn count(line: &str, field: &str) -> u64 {
    line.split_whitespace()
        .find_map(|word| word.strip_prefix(field))
        .and_then(|value| value.parse().ok())
        .unwrap_or_else(|| panic!("missing {field} count in {line}"))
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

#[test]
fn three_processes_echo_each_other() {
    let directory = tempfile::tempdir().expect("fresh cluster directory");
    let base = 20_000 + u16::try_from(std::process::id() % 20_000).unwrap();
    let addrs: Vec<_> = (0..3).map(|i| format!("127.0.0.1:{}", base + i)).collect();

    let mut children = Children::default();
    children.0.push(spawn_node(0, &addrs, directory.path()));
    children.0.push(spawn_node(1, &addrs, directory.path()));
    let remaining = delay_last_peer(directory.path(), &addrs[..2], &mut children);
    let clock = RealEnv::run(|env| std::future::ready(*env.clock()));
    let start = clock.now();
    children.0.push(spawn_node(2, &addrs, directory.path()));
    wait_for_exit(&mut children, clock, start + OBSERVATION, start + remaining);
    for (i, child) in children.0.drain(..).enumerate() {
        let output = child.wait_with_output().expect("collect echo output");
        let final_pongs = check_output(i, &output);
        let stdout = String::from_utf8_lossy(&output.stdout);
        let release = stdout
            .lines()
            .find(|line| line.starts_with("startup pongs="))
            .expect("startup report");
        assert!(
            final_pongs > count(release, "pongs="),
            "node {i} served no more pongs during observation: {stdout}"
        );
    }
}

#[test]
fn echo_without_a_startup_directory_serves_and_exits() {
    let directory = tempfile::tempdir().expect("fresh journal directory");
    let port = 40_000 + u16::try_from(std::process::id() % 20_000).unwrap();
    let address = format!("127.0.0.1:{port}");
    let duration = Duration::from_secs(1);
    let clock = RealEnv::run(|env| std::future::ready(*env.clock()));
    let start = clock.now();
    let mut children = Children::default();
    children.0.push(
        echo_command(&address, &address, duration, directory.path())
            .spawn()
            .expect("spawn echo"),
    );
    wait_for_exit(
        &mut children,
        clock,
        start + duration,
        start + Duration::from_secs(60),
    );
    let output = children
        .0
        .pop()
        .unwrap()
        .wait_with_output()
        .expect("collect echo output");
    check_output(0, &output);
    assert!(
        !String::from_utf8_lossy(&output.stdout).contains("startup "),
        "ordinary echo printed a startup report"
    );
}
