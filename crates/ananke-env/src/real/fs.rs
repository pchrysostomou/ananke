use std::future::Future;
use std::io::{self, Read};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use bytes::Bytes;

use super::watch::Runs;
use crate::{File, FileSystem, OpenOptions};

/// The real filesystem. Every operation runs on tokio's blocking pool so it never
/// stalls the async workers.
#[derive(Clone, Debug)]
pub struct RealFs {
    runs: Runs,
}

impl RealFs {
    pub(super) fn new(runs: Runs) -> Self {
        Self { runs }
    }
}

/// A lock that this process has on a file. It ends when this is dropped, and with the process, however that
/// ends.
#[derive(Debug)]
pub struct Lock {
    _file: std::fs::File,
}

/// What only a real disk has, so the [`FileSystem`] trait does not (D-299).
impl RealFs {
    /// Takes the lock on the file at `path`, which is made if it is missing. `None` where another process
    /// has it.
    ///
    /// # Errors
    ///
    /// The file cannot be opened, or its file system has no locks.
    pub async fn lock(&self, path: &Path) -> io::Result<Option<Lock>> {
        let path: Arc<Path> = path.into();
        let at = path.clone();
        let take = move || {
            let file = std::fs::File::options()
                .create(true)
                .truncate(false)
                .write(true)
                .open(at)?;
            match file.try_lock() {
                Ok(()) => Ok(Some(Lock { _file: file })),
                Err(std::fs::TryLockError::WouldBlock) => Ok(None),
                Err(std::fs::TryLockError::Error(e)) => Err(e),
            }
        };
        self.runs.blocking("lock", &path, take).await
    }

    /// How many bytes this process can still write to the disk that holds `path`.
    ///
    /// # Errors
    ///
    /// The system does not say.
    pub async fn free(&self, path: &Path) -> io::Result<u64> {
        let path: Arc<Path> = path.into();
        let at = path.clone();
        let ask = move || {
            let disk = rustix::fs::statvfs(&*at)?;
            Ok(disk.f_bavail.saturating_mul(disk.f_frsize))
        };
        self.runs.blocking("free space", &path, ask).await
    }
}

fn std_options(options: OpenOptions) -> std::fs::OpenOptions {
    let mut std = std::fs::OpenOptions::new();
    std.read(options.is_read())
        .write(options.is_write())
        .create(options.is_create())
        .create_new(options.is_create_new())
        .truncate(options.is_truncate());
    std
}

impl FileSystem for RealFs {
    type File = RealFile;

    fn open(
        &self,
        path: &Path,
        options: OpenOptions,
    ) -> impl Future<Output = io::Result<RealFile>> + Send {
        let path: Arc<Path> = path.into();
        let runs = self.runs.clone();
        async move {
            let at = path.clone();
            let open = move || std_options(options).open(at);
            let file = Arc::new(runs.blocking("open", &path, open).await?);
            Ok(RealFile { file, path, runs })
        }
    }

    fn create_dir_all(&self, path: &Path) -> impl Future<Output = io::Result<()>> + Send {
        let path: Arc<Path> = path.into();
        let runs = self.runs.clone();
        let at = path.clone();
        async move {
            runs.blocking("making", &path, move || make_dirs(&at, sync_path))
                .await
        }
    }

    fn read_dir(&self, path: &Path) -> impl Future<Output = io::Result<Vec<PathBuf>>> + Send {
        let path: Arc<Path> = path.into();
        let runs = self.runs.clone();
        let at = path.clone();
        async move {
            runs.blocking("listing", &path, move || {
                let mut names = std::fs::read_dir(at)?
                    .map(|entry| entry.map(|e| PathBuf::from(e.file_name())))
                    .collect::<io::Result<Vec<_>>>()?;
                names.sort();
                Ok(names)
            })
            .await
        }
    }

    fn rename(&self, from: &Path, to: &Path) -> impl Future<Output = io::Result<()>> + Send {
        let (path, to): (Arc<Path>, _) = (from.into(), to.to_path_buf());
        let runs = self.runs.clone();
        let at = path.clone();
        async move {
            runs.blocking("renaming", &path, move || std::fs::rename(at, to))
                .await
        }
    }

    fn remove_file(&self, path: &Path) -> impl Future<Output = io::Result<()>> + Send {
        let path: Arc<Path> = path.into();
        let runs = self.runs.clone();
        let at = path.clone();
        async move {
            runs.blocking("removal", &path, move || std::fs::remove_file(at))
                .await
        }
    }

    fn sync_dir(&self, path: &Path) -> impl Future<Output = io::Result<()>> + Send {
        let path: Arc<Path> = path.into();
        let runs = self.runs.clone();
        let at = path.clone();
        async move { runs.blocking("sync", &path, move || sync_path(&at)).await }
    }

    fn sync_left_behind(&self, path: &Path) -> impl Future<Output = io::Result<()>> + Send {
        let path: Arc<Path> = path.into();
        let runs = self.runs.clone();
        let at = path.clone();
        async move {
            runs.blocking("sync", &path, move || make_durable(&at))
                .await
        }
    }
}

/// Syncs the directory at `path`, or the file there once what is read of it has been written over
/// itself. A system may take a page for written after a sync that failed. Then the page is read as
/// before and is not on the disk, and a plain sync leaves it out.
// D-275
fn make_durable(path: &Path) -> io::Result<()> {
    if path.is_dir() {
        return sync_path(path);
    }
    let file = std::fs::File::options().read(true).write(true).open(path)?;
    let mut held = Vec::new();
    (&file).read_to_end(&mut held)?;
    file.write_all_at(&held, 0)?;
    file.sync_all()
}

/// Syncs the directory at `path`.
fn sync_path(path: &Path) -> io::Result<()> {
    std::fs::File::open(path)?.sync_all()
}

/// The directory that holds the name of `path`.
fn holder_of(path: &Path) -> Option<&Path> {
    let holder = path.parent()?;
    Some(if holder.as_os_str().is_empty() {
        Path::new(".")
    } else {
        holder
    })
}

/// Creates `path` and what is missing above it, the uppermost first, and gives `sync` the directory
/// that holds each name before it makes the next. Without that a loss of power takes a new store
/// with everything in it, however much of that was synced.
///
/// A process that was killed here leaves at most the lowest directory that is there with its name
/// unsynced. So that one's comes first, also where nothing is missing.
// D-275
fn make_dirs(path: &Path, mut sync: impl FnMut(&Path) -> io::Result<()>) -> io::Result<()> {
    let (mut lowest, mut missing) = (path, Vec::new());
    while !lowest.is_dir() {
        missing.push(lowest);
        let Some(holder) = holder_of(lowest) else {
            break;
        };
        lowest = holder;
    }
    if let Some(holder) = holder_of(lowest) {
        match sync(holder) {
            // No earlier process of ours made anything in a directory that this one may not read,
            // or that nobody can write.
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::PermissionDenied | io::ErrorKind::ReadOnlyFilesystem
                ) => {}
            synced => synced?,
        }
    }
    for dir in missing.into_iter().rev() {
        match std::fs::create_dir(dir) {
            // Somebody else made it meanwhile.
            Err(_) if dir.is_dir() => {}
            made => made?,
        }
        if let Some(holder) = holder_of(dir) {
            sync(holder)?;
        }
    }
    Ok(())
}

/// An open file on the real filesystem. Clones share the same descriptor.
#[derive(Clone, Debug)]
pub struct RealFile {
    file: Arc<std::fs::File>,
    path: Arc<Path>,
    runs: Runs,
}

impl File for RealFile {
    fn read_at(&self, offset: u64, len: usize) -> impl Future<Output = io::Result<Bytes>> + Send {
        let (file, path) = (self.file.clone(), self.path.clone());
        let runs = self.runs.clone();
        async move {
            runs.blocking("read", &path, move || {
                let mut buf = vec![0u8; len];
                let mut filled = 0;
                while filled < len {
                    match file.read_at(&mut buf[filled..], offset + filled as u64) {
                        Ok(0) => break,
                        Ok(n) => filled += n,
                        Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                        Err(e) => return Err(e),
                    }
                }
                buf.truncate(filled);
                Ok(Bytes::from(buf))
            })
            .await
        }
    }

    fn write_at(&self, offset: u64, data: Bytes) -> impl Future<Output = io::Result<()>> + Send {
        let (file, path) = (self.file.clone(), self.path.clone());
        let runs = self.runs.clone();
        async move {
            runs.blocking("write", &path, move || file.write_all_at(&data, offset))
                .await
        }
    }

    fn size(&self) -> impl Future<Output = io::Result<u64>> + Send {
        let (file, path) = (self.file.clone(), self.path.clone());
        let runs = self.runs.clone();
        async move {
            runs.blocking("size", &path, move || file.metadata().map(|m| m.len()))
                .await
        }
    }

    fn set_size(&self, size: u64) -> impl Future<Output = io::Result<()>> + Send {
        let (file, path) = (self.file.clone(), self.path.clone());
        let runs = self.runs.clone();
        async move {
            runs.blocking("cut", &path, move || file.set_len(size))
                .await
        }
    }

    fn sync(&self) -> impl Future<Output = io::Result<()>> + Send {
        let (file, path) = (self.file.clone(), self.path.clone());
        let runs = self.runs.clone();
        async move { runs.blocking("sync", &path, move || file.sync_all()).await }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each new directory has its name synced before the next one is made in it. The lowest one
    /// that was there has its name synced first, since a process that was killed may have made it.
    /// The syncs are real ones, on a real disk, and are counted.
    // D-275
    #[test]
    fn a_new_directory_has_its_name_on_the_disk() {
        let base = std::env::temp_dir().join(format!("ananke-dirs-{}", std::process::id()));
        std::fs::create_dir(&base).unwrap();
        let [a, b, c] = ["a", "a/b", "a/b/c"].map(|name| base.join(name));
        // Every sync, with how many of the three directories there were.
        let synced = |path: &Path| {
            let mut synced = Vec::new();
            let made = make_dirs(path, |dir| {
                let there = [&a, &b, &c].iter().filter(|dir| dir.is_dir()).count();
                synced.push((dir.to_path_buf(), there));
                sync_path(dir)
            });
            made.map(|()| synced)
        };
        let above = base.parent().unwrap().to_path_buf();
        let all = vec![
            (above, 0),
            (base.clone(), 1),
            (a.clone(), 2),
            (b.clone(), 3),
        ];
        assert_eq!(synced(&c).unwrap(), all);
        assert_eq!(synced(&c).unwrap(), vec![(b.clone(), 3)]);
        std::fs::remove_dir(&c).unwrap();
        assert_eq!(synced(&c).unwrap(), vec![(a.clone(), 2), (b.clone(), 3)]);
        // A file in the way is an error.
        std::fs::write(base.join("file"), b"").unwrap();
        assert!(synced(&base.join("file/under")).is_err());
        // So is each sync that fails, and no directory is made after it.
        for good in 0..3 {
            let [new, under] = ["", "/under"].map(|name| base.join(format!("new-{good}{name}")));
            let mut asked = 0;
            let made = make_dirs(&under, |dir| {
                asked += 1;
                if asked > good {
                    return Err(io::Error::other("no disk"));
                }
                sync_path(dir)
            });
            assert_eq!(made.unwrap_err().to_string(), "no disk", "after {good}");
            assert_eq!([new.is_dir(), under.is_dir()], [good > 0, good > 1]);
        }
        std::fs::remove_dir_all(&base).unwrap();
    }

    /// What an earlier process left in a file is written again, not only synced: the time of the
    /// file's last write moves, and its bytes stay.
    // D-275
    #[test]
    fn what_was_left_behind_is_written_again_as_it_is() {
        let base = std::env::temp_dir().join(format!("ananke-left-{}", std::process::id()));
        std::fs::create_dir(&base).unwrap();
        let path = base.join("left");
        let bytes: Vec<u8> = (0..100_000_u32).flat_map(u32::to_le_bytes).collect();
        std::fs::write(&path, &bytes).unwrap();
        let file = std::fs::File::options().write(true).open(&path).unwrap();
        file.set_modified(std::time::UNIX_EPOCH).unwrap();
        make_durable(&path).unwrap();
        assert_ne!(
            file.metadata().unwrap().modified().unwrap(),
            std::time::UNIX_EPOCH
        );
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
        make_durable(&base).unwrap();
        let missing = make_durable(&base.join("missing")).unwrap_err();
        assert_eq!(missing.kind(), io::ErrorKind::NotFound);
        std::fs::remove_dir_all(&base).unwrap();
    }
}
