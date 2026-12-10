//! Real-environment integration test (SPEC.md §9.3). All three shipped echo processes
//! must exchange traffic over loopback and report clean journals, even with a late peer.

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::time::Duration;

use ananke_env::{Clock, Environment, FileSystem, RealEnv};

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

fn spawn_node(index: usize, addrs: &[String], directory: &Path) -> Child {
    let peers: Vec<_> = addrs
        .iter()
        .enumerate()
        .filter(|(i, _)| *i != index)
        .map(|(_, peer)| peer.as_str())
        .collect();
    Command::new(env!("CARGO_BIN_EXE_ananke-server"))
        .args([
            "echo",
            "--listen",
            &addrs[index],
            "--peers",
            &peers.join(","),
            "--duration-secs",
        ])
        .arg(OBSERVATION.as_secs().to_string())
        .arg("--journal")
        .arg(directory.join(format!("journal-{index}")))
        .arg("--startup-dir")
        .arg(directory)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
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

fn check_output(i: usize, output: &Output) {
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
    for field in ["pongs=", "written="] {
        let value = stdout
            .split_whitespace()
            .find_map(|word| word.strip_prefix(field))
            .and_then(|v| v.parse::<u64>().ok());
        assert!(
            value.is_some_and(|count| count > 0),
            "node {i} did not make progress on {field}: {stdout}"
        );
    }
}

#[test]
fn three_processes_echo_each_other() {
    let directory =
        tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).expect("fresh cluster directory");
    let base = 20_000 + u16::try_from(std::process::id() % 20_000).unwrap();
    let addrs: Vec<_> = (0..3).map(|i| format!("127.0.0.1:{}", base + i)).collect();

    let mut children = Children::default();
    children.0.push(spawn_node(0, &addrs, directory.path()));
    children.0.push(spawn_node(1, &addrs, directory.path()));
    let remaining = delay_last_peer(directory.path(), &addrs[..2], &mut children);
    children.0.push(spawn_node(2, &addrs, directory.path()));
    let processes = &mut children.0;
    RealEnv::run(|env| async move {
        let deadline = env.clock().now() + remaining;
        while processes
            .iter_mut()
            .any(|child| child.try_wait().unwrap().is_none())
        {
            assert!(env.clock().now() < deadline, "echo children did not exit");
            env.clock().sleep(Duration::from_millis(20)).await;
        }
    });
    for (i, child) in children.0.drain(..).enumerate() {
        check_output(i, &child.wait_with_output().expect("collect echo output"));
    }
}
