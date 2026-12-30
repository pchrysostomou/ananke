//! Real-environment integration tests: few and slow by design (SPEC.md §9.3). They reach
//! the real clock and disk only through `RealEnv`.

use std::path::PathBuf;
use std::time::Duration;

use ananke_env::{Clock, Environment, File, FileSystem, OpenOptions, RealEnv, Rng, det_hash_map};
use bytes::Bytes;

#[test]
fn clock_is_monotonic_and_timers_wait() {
    RealEnv::run(|env| async move {
        let clock = env.clock();
        let a = clock.now();
        let b = clock.now();
        assert!(b >= a);

        let start = clock.now();
        clock.sleep(Duration::from_millis(20)).await;
        assert!(clock.now() - start >= Duration::from_millis(20));

        // sleep_until in the past resolves immediately.
        clock.sleep_until(start).await;

        // The wall clock is after 2020-01-01T00:00:00Z.
        assert!(clock.wall().as_unix_nanos() > 1_577_836_800 * 1_000_000_000);
    });
}

#[test]
fn filesystem_round_trip() {
    let dir = tempfile::tempdir().unwrap();
    RealEnv::run(|env| async move {
        let fs = env.fs();
        let sub = dir.path().join("a").join("b");
        fs.create_dir_all(&sub).await.unwrap();
        fs.create_dir_all(&sub).await.unwrap(); // idempotent

        let path = sub.join("log");
        let rw = OpenOptions::new().read(true).write(true).create_new(true);
        let file = fs.open(&path, rw).await.unwrap();
        file.write_at(0, Bytes::from_static(b"hello "))
            .await
            .unwrap();
        file.write_at(6, Bytes::from_static(b"world"))
            .await
            .unwrap();
        file.sync().await.unwrap();

        assert_eq!(file.size().await.unwrap(), 11);
        assert_eq!(
            file.read_at(0, 11).await.unwrap(),
            Bytes::from_static(b"hello world")
        );
        assert_eq!(
            file.read_at(6, 100).await.unwrap(),
            Bytes::from_static(b"world"),
            "short read at EOF"
        );
        assert!(file.read_at(11, 4).await.unwrap().is_empty());

        file.set_size(5).await.unwrap();
        assert_eq!(
            file.read_at(0, 11).await.unwrap(),
            Bytes::from_static(b"hello")
        );
        file.set_size(7).await.unwrap();
        assert_eq!(
            file.read_at(0, 11).await.unwrap(),
            Bytes::from_static(b"hello\0\0")
        );

        // create_new refuses to clobber.
        let err = fs.open(&path, rw).await.unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::AlreadyExists);

        // Directory listing is sorted regardless of creation order.
        for name in ["c", "a", "b"] {
            fs.open(&sub.join(name), OpenOptions::new().write(true).create(true))
                .await
                .unwrap();
        }
        let listed = fs.read_dir(&sub).await.unwrap();
        assert_eq!(listed, ["a", "b", "c", "log"].map(PathBuf::from));

        let renamed = sub.join("log.1");
        fs.rename(&path, &renamed).await.unwrap();
        fs.sync_dir(&sub).await.unwrap();
        let reopened = fs
            .open(&renamed, OpenOptions::new().read(true))
            .await
            .unwrap();
        assert_eq!(
            reopened.read_at(0, 5).await.unwrap(),
            Bytes::from_static(b"hello")
        );

        for name in ["a", "b", "c", "log.1"] {
            fs.remove_file(&sub.join(name)).await.unwrap();
        }
        assert!(fs.read_dir(&sub).await.unwrap().is_empty());
        let err = fs
            .open(&renamed, OpenOptions::new().read(true))
            .await
            .unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::NotFound);
    });
}

/// Under `RealEnv` a range's stream is OS entropy like every other (D-057): two draws
/// of one range, and draws of two ranges, differ but for a 2^-64 chance each.
// PROPOSED(D-057): a named stream per node and range through the environment.
#[test]
fn a_range_stream_is_os_entropy() {
    RealEnv::run(|env| async move {
        let one = env.range_rng(1);
        let (a, b) = (one.next_u64(), one.next_u64());
        assert_ne!(a, b);
        assert_ne!(env.range_rng(2).next_u64(), env.range_rng(2).next_u64());
    });
}

#[test]
fn rng_draws_fresh_entropy_and_seeds_maps() {
    RealEnv::run(|env| async move {
        let rng = env.rng();
        let mut a = [0u8; 32];
        let mut b = [0u8; 32];
        rng.fill_bytes(&mut a);
        rng.fill_bytes(&mut b);
        assert_ne!(a, b);
        assert!(rng.below(10) < 10);

        let mut map = det_hash_map(rng);
        map.insert("k", 1);
        assert_eq!(map.get("k"), Some(&1));
    });
}

#[test]
fn spawn_runs_tasks_and_abort_cancels_them() {
    RealEnv::run(|env| async move {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let handle = env.spawn("answer", async move {
            tx.send(42).ok();
        });
        assert_eq!(handle.name(), "answer");
        assert_eq!(rx.await.unwrap(), 42);

        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let inner = env.clone();
        let sleeper = env.spawn("sleeper", async move {
            inner.clock().sleep(Duration::from_secs(60)).await;
            tx.send(()).ok();
        });
        assert!(sleeper.id() > handle.id());
        sleeper.abort();
        assert!(rx.await.is_err(), "aborted task must not reach its send");
    });
}

use std::future::Future;

use ananke_env::{MAX_FRAME_LEN, Network, Socket};

/// Resolves `fut` or gives up after `limit` on the environment's clock.
async fn within<T>(clock: &impl Clock, limit: Duration, fut: impl Future<Output = T>) -> Option<T> {
    tokio::select! {
        value = fut => Some(value),
        () = clock.sleep(limit) => None,
    }
}

/// A Tokio cancellation drops the future outside its poll. Its destructor can
/// itself panic, even if the task had always returned Pending.
async fn exercise_cancellation_panic(env: RealEnv) {
    struct PanicOnDrop;
    impl Drop for PanicOnDrop {
        fn drop(&mut self) {
            panic!("intentional cancellation panic");
        }
    }

    let (entered, wait) = tokio::sync::oneshot::channel();
    let (lifetime, task_ended) = tokio::sync::oneshot::channel::<()>();
    let handle = env.spawn("cancel-probe", async move {
        let _lifetime = lifetime;
        let _guard = PanicOnDrop;
        entered.send(()).unwrap();
        std::future::pending::<()>().await;
    });
    wait.await.unwrap();
    handle.abort();
    within(env.clock(), Duration::from_secs(5), task_ended)
        .await
        .expect("cancelled task ended")
        .unwrap_err();
}

/// The lifetime sender drops during the panic unwind and wakes the sibling.
/// The single worker aborts before it can poll the sibling again.
async fn exercise_task_panic(env: RealEnv, case: &str) {
    use tokio::sync::oneshot;

    if case == "cancel-drop" {
        exercise_cancellation_panic(env).await;
        return;
    }
    let (release, released) = oneshot::channel();
    let (entered, wait_for_entry) = oneshot::channel();
    let (lifetime, task_ended) = oneshot::channel::<()>();
    let (done, sibling_done) = oneshot::channel();
    env.spawn("sibling", async move {
        wait_for_entry.await.unwrap();
        let _ = release.send(());
        assert!(task_ended.await.is_err());
        eprintln!("sibling ran after the panic");
        let _ = done.send(());
    });

    let after_await = case == "after-await";
    let handle = env.spawn("boundary-probe", async move {
        let _lifetime = lifetime;
        entered.send(()).unwrap();
        if after_await {
            released.await.unwrap();
        }
        panic!("intentional task boundary panic");
    });
    assert_eq!(handle.id().get(), 2);
    drop(handle);
    within(env.clock(), Duration::from_secs(5), sibling_done)
        .await
        .expect("sibling or abort")
        .unwrap();
}

fn assert_task_panic_aborts(test: &str, run_child: impl FnOnce(String)) {
    use std::os::unix::process::ExitStatusExt;
    use std::process::{Command, Stdio};

    const CASE: &str = "ANANKE_REAL_TASK_PANIC_TEST_CASE";
    if let Ok(case) = std::env::var(CASE) {
        run_child(case);
        return;
    }
    let child = |case: &str| {
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args(["--exact", test, "--nocapture"])
            .env(CASE, case)
            .env("TOKIO_WORKER_THREADS", "1");
        command
    };
    for (case, message, task) in [
        (
            "first-poll",
            "intentional task boundary panic",
            "task#2 (boundary-probe)",
        ),
        (
            "after-await",
            "intentional task boundary panic",
            "task#2 (boundary-probe)",
        ),
        (
            "cancel-drop",
            "intentional cancellation panic",
            "task#1 (cancel-probe)",
        ),
    ] {
        let output = child(case).output().expect("run the isolated panic case");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(
            output.status.signal(),
            Some(libc::SIGABRT),
            "{case}: {stderr}"
        );
        assert_eq!(stderr.matches(message).count(), 1, "{case}: {stderr}");
        let diagnostic = format!("{task} panicked, aborting");
        assert_eq!(
            stderr.lines().filter(|line| *line == diagnostic).count(),
            1,
            "{case}: {stderr}"
        );
        assert!(
            !stderr.contains("sibling ran after the panic"),
            "{case}: {stderr}"
        );
    }

    // With no pipe reader, the diagnostic write fails. The boundary must still abort.
    let (reader, writer) = std::io::pipe().unwrap();
    drop(reader);
    let status = child("first-poll")
        .stderr(writer)
        .stdout(Stdio::null())
        .status()
        .expect("run the panic case with a broken stderr");
    assert_eq!(
        status.signal(),
        Some(libc::SIGABRT),
        "{test}: broken stderr"
    );
}

#[test]
fn a_detached_task_panic_aborts_real_env_run() {
    assert_task_panic_aborts("a_detached_task_panic_aborts_real_env_run", |case| {
        RealEnv::run(|env| async move { exercise_task_panic(env, &case).await });
    });
}

#[test]
fn a_detached_task_panic_aborts_the_embedding_process() {
    assert_task_panic_aborts(
        "a_detached_task_panic_aborts_the_embedding_process",
        |case| {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .enable_all()
                .build()
                .unwrap();
            let env = RealEnv::from_handle(runtime.handle().clone());
            runtime.block_on(exercise_task_panic(env, &case));
        },
    );
}

#[test]
fn an_embedder_can_still_catch_its_own_panic() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let _env = RealEnv::from_handle(runtime.handle().clone());
    let panic = std::panic::catch_unwind(|| panic!("intentional embedder panic"));
    assert!(panic.is_err());
}

#[test]
fn a_pending_detached_task_is_cancelled_at_runtime_shutdown() {
    let (lifetime, mut task_ended) = tokio::sync::oneshot::channel::<()>();
    RealEnv::run(|env| async move {
        let (entered, wait_for_entry) = tokio::sync::oneshot::channel();
        env.spawn("pending", async move {
            let _lifetime = lifetime;
            entered.send(()).unwrap();
            std::future::pending::<()>().await;
        });
        wait_for_entry.await.unwrap();
    });
    assert_eq!(
        task_ended.try_recv(),
        Err(tokio::sync::oneshot::error::TryRecvError::Closed)
    );
}

fn frame(n: u32) -> Bytes {
    Bytes::copy_from_slice(&n.to_be_bytes())
}

fn number(msg: &Bytes) -> u32 {
    u32::from_be_bytes(msg[..].try_into().unwrap())
}

const RECV_LIMIT: Duration = Duration::from_secs(10);

#[test]
fn sockets_exchange_messages_both_ways() {
    RealEnv::run(|env| async move {
        let net = env.net();
        let a = net.bind("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let b = net.bind("127.0.0.1:0".parse().unwrap()).await.unwrap();
        assert_ne!(a.local_addr().port(), 0);

        a.send(b.local_addr(), Bytes::from_static(b"ping"))
            .await
            .unwrap();
        let (from, msg) = within(env.clock(), RECV_LIMIT, b.recv())
            .await
            .expect("b never received")
            .unwrap();
        assert_eq!((from, msg), (a.local_addr(), Bytes::from_static(b"ping")));

        b.send(from, Bytes::from_static(b"pong")).await.unwrap();
        let (from, msg) = within(env.clock(), RECV_LIMIT, a.recv())
            .await
            .expect("a never received")
            .unwrap();
        assert_eq!((from, msg), (b.local_addr(), Bytes::from_static(b"pong")));

        // Ordering holds on one live connection.
        for n in 0..100 {
            a.send(b.local_addr(), frame(n)).await.unwrap();
        }
        for n in 0..100 {
            let (_, msg) = within(env.clock(), RECV_LIMIT, b.recv())
                .await
                .expect("stream stalled")
                .unwrap();
            assert_eq!(number(&msg), n);
        }

        // Oversized frames are refused at send time; sending to nobody is not an error.
        let err = a
            .send(b.local_addr(), Bytes::from(vec![0u8; MAX_FRAME_LEN + 1]))
            .await
            .unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
        a.send("127.0.0.1:1".parse().unwrap(), Bytes::from_static(b"void"))
            .await
            .unwrap();
    });
}

/// D-015, D-307: kill the connection mid-traffic; the pair must recover. Frames may be lost with
/// the connection, and none comes twice.
#[test]
fn killed_connection_recovers_without_duplicates() {
    RealEnv::run(|env| async move {
        let net = env.net();
        let a = net.bind("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let b1 = net.bind("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let b_addr = b1.local_addr();

        // Phase 1: a live connection delivers 0..10 in order.
        for n in 0..10 {
            a.send(b_addr, frame(n)).await.unwrap();
        }
        for n in 0..10 {
            let (from, msg) = within(env.clock(), RECV_LIMIT, b1.recv())
                .await
                .expect("phase 1 stalled")
                .unwrap();
            assert_eq!(from, a.local_addr());
            assert_eq!(number(&msg), n);
        }

        // Kill: dropping b1 closes its listener and the accepted connection. A frame that is
        // written into the dead connection is lost. The sender sees the end by itself or by a
        // write that fails, and what is still queued then waits for the next connection.
        drop(b1);
        for n in 10..20 {
            a.send(b_addr, frame(n)).await.unwrap();
        }
        env.clock().sleep(Duration::from_millis(200)).await;

        // Recover: a fresh socket on the same address.
        let b2 = net.bind(b_addr).await.unwrap();
        for n in 20..30 {
            a.send(b_addr, frame(n)).await.unwrap();
        }
        let mut got = Vec::new();
        loop {
            let (from, msg) = within(env.clock(), RECV_LIMIT, b2.recv())
                .await
                .expect("never recovered")
                .unwrap();
            assert_eq!(from, a.local_addr());
            got.push(number(&msg));
            if got.last() == Some(&29) {
                break;
            }
        }

        // Nothing that b1 had is delivered again, and what survives is one contiguous in-order
        // tail. It begins with frame 10 where the sender saw the end before it wrote that one.
        assert!(got[0] >= 10, "b1 had frame {} already: {got:?}", got[0]);
        let expected: Vec<u32> = (got[0]..30).collect();
        assert_eq!(got, expected, "tail must be contiguous with no duplicates");
    });
}
