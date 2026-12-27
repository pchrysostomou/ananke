//! The simulator's environment with a disk whose syncs of the log fail when a test says so. The
//! simulated disk itself loses a sync, and never fails one.
// D-266

use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use ananke_env::sim::SimEnv;
use ananke_env::{Decision, Environment, File, FileSystem, OpenOptions, TaskHandle, TraceEvent};
use bytes::Bytes;

type Inner = <SimEnv as Environment>::Fs;

/// [`SimEnv`] over [`FailingFs`].
#[derive(Clone)]
pub struct FailingEnv {
    env: SimEnv,
    fs: FailingFs,
}

/// The node's file system, whose next syncs of a segment of the log fail.
#[derive(Clone)]
pub struct FailingFs {
    env: SimEnv,
    fails: Arc<AtomicUsize>,
}

/// A file of [`FailingFs`].
pub struct FailingFile {
    file: <Inner as FileSystem>::File,
    /// How many syncs are still to fail, for a segment of the log.
    fails: Option<Arc<AtomicUsize>>,
}

impl FailingEnv {
    pub fn new(env: SimEnv) -> Self {
        let fs = FailingFs {
            env: env.clone(),
            fails: Arc::default(),
        };
        Self { env, fs }
    }

    /// The next `count` syncs of the log's segments fail. They leave on the disk what was there.
    pub fn fail_syncs(&self, count: usize) {
        self.fs.fails.store(count, Ordering::SeqCst);
    }
}

impl Environment for FailingEnv {
    type Clock = <SimEnv as Environment>::Clock;
    type Fs = FailingFs;
    type Net = <SimEnv as Environment>::Net;
    type Rng = <SimEnv as Environment>::Rng;

    fn clock(&self) -> &Self::Clock {
        self.env.clock()
    }

    fn fs(&self) -> &Self::Fs {
        &self.fs
    }

    fn net(&self) -> &Self::Net {
        self.env.net()
    }

    fn rng(&self) -> &Self::Rng {
        self.env.rng()
    }

    fn sched_rng(&self) -> &Self::Rng {
        self.env.sched_rng()
    }

    fn range_rng(&self, range: u64) -> Self::Rng {
        self.env.range_rng(range)
    }

    fn spawn<F: Future<Output = ()> + Send + 'static>(
        &self,
        name: &'static str,
        f: F,
    ) -> TaskHandle {
        self.env.spawn(name, f)
    }

    fn trace(&self, event: TraceEvent) {
        self.env.trace(event);
    }

    fn decision(&self) -> Decision {
        self.env.decision()
    }

    fn trace_decided(&self, decided: Decision, event: TraceEvent) {
        self.env.trace_decided(decided, event);
    }
}

impl FileSystem for FailingFs {
    type File = FailingFile;

    async fn open(&self, path: &Path, options: OpenOptions) -> io::Result<FailingFile> {
        let log = path.extension().is_some_and(|extension| extension == "wal");
        Ok(FailingFile {
            file: self.env.fs().open(path, options).await?,
            fails: log.then(|| self.fails.clone()),
        })
    }

    async fn create_dir_all(&self, path: &Path) -> io::Result<()> {
        self.env.fs().create_dir_all(path).await
    }

    async fn read_dir(&self, path: &Path) -> io::Result<Vec<PathBuf>> {
        self.env.fs().read_dir(path).await
    }

    async fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.env.fs().rename(from, to).await
    }

    async fn remove_file(&self, path: &Path) -> io::Result<()> {
        self.env.fs().remove_file(path).await
    }

    async fn sync_dir(&self, path: &Path) -> io::Result<()> {
        self.env.fs().sync_dir(path).await
    }

    async fn sync_left_behind(&self, path: &Path) -> io::Result<()> {
        self.env.fs().sync_left_behind(path).await
    }
}

impl File for FailingFile {
    async fn read_at(&self, offset: u64, len: usize) -> io::Result<Bytes> {
        self.file.read_at(offset, len).await
    }

    async fn write_at(&self, offset: u64, data: Bytes) -> io::Result<()> {
        self.file.write_at(offset, data).await
    }

    async fn size(&self) -> io::Result<u64> {
        self.file.size().await
    }

    async fn set_size(&self, size: u64) -> io::Result<()> {
        self.file.set_size(size).await
    }

    async fn sync(&self) -> io::Result<()> {
        let one_less = |left: usize| left.checked_sub(1);
        if let Some(fails) = &self.fails
            && fails
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, one_less)
                .is_ok()
        {
            return Err(io::Error::other("the disk failed the sync"));
        }
        self.file.sync().await
    }
}
