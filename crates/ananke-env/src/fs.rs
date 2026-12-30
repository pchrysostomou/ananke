//! The [`FileSystem`] and [`File`] traits (SPEC.md §1.1).
//!
//! The API is positional (`read_at` / `write_at`) rather than cursor-based: it is what a
//! log-structured engine needs, it needs no lock around a shared cursor, and it maps
//! directly onto `pread` / `pwrite`. Durability is explicit: nothing is durable until
//! [`File::sync`] returns, and a rename is not durable until [`FileSystem::sync_dir`] on
//! the parent directory returns (SPEC.md §1.3).

use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};

use bytes::Bytes;

/// `error` once more, for one more of those who asked for what it refused: an [`io::Error`] has no clone.
///
/// Where the system gave it, its number stays with it. The program tells an error of the disk by that number
/// from all others (D-299), and a copy of the text alone has none.
#[must_use]
pub fn copy_of(error: &io::Error) -> io::Error {
    let inner = error.get_ref();
    if let Some(&ErrorWhile { doing, ref error }) = inner.and_then(|inner| inner.downcast_ref()) {
        return error_while(doing, copy_of(error));
    }
    match error.raw_os_error() {
        Some(number) => io::Error::from_raw_os_error(number),
        None => io::Error::new(error.kind(), error.to_string()),
    }
}

/// `error`, and before its text what it ended: `doing`, as in "reading the store's format".
///
/// It has the kind of `error` and keeps it as its source, so [`system_number`] still finds the number.
// D-299
#[must_use]
pub fn error_while(doing: &'static str, error: io::Error) -> io::Error {
    io::Error::new(error.kind(), ErrorWhile { doing, error })
}

/// The number that the system gave `error`, or gave one that `error` was made from and keeps as its source.
// D-299
#[must_use]
pub fn system_number(error: &io::Error) -> Option<i32> {
    let mut next: Option<&(dyn std::error::Error + 'static)> = Some(error);
    while let Some(error) = next {
        let given = error.downcast_ref().and_then(io::Error::raw_os_error);
        if given.is_some() {
            return given;
        }
        next = error.source();
    }
    None
}

/// What [`error_while`] makes.
#[derive(Debug)]
struct ErrorWhile {
    doing: &'static str,
    error: io::Error,
}

impl std::fmt::Display for ErrorWhile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.doing, self.error)
    }
}

impl std::error::Error for ErrorWhile {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.error)
    }
}

/// How to open a file. The subset of `std::fs::OpenOptions` ananke uses.
///
/// `create`, `create_new` and `truncate` require `write`, as in `std`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OpenOptions {
    read: bool,
    write: bool,
    create: bool,
    create_new: bool,
    truncate: bool,
}

impl OpenOptions {
    /// No access requested; chain the setters before opening.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Open for reading.
    #[must_use]
    pub fn read(mut self, read: bool) -> Self {
        self.read = read;
        self
    }

    /// Open for writing.
    #[must_use]
    pub fn write(mut self, write: bool) -> Self {
        self.write = write;
        self
    }

    /// Create the file if it does not exist.
    #[must_use]
    pub fn create(mut self, create: bool) -> Self {
        self.create = create;
        self
    }

    /// Create the file, failing if it already exists.
    #[must_use]
    pub fn create_new(mut self, create_new: bool) -> Self {
        self.create_new = create_new;
        self
    }

    /// Truncate the file to zero length on open.
    #[must_use]
    pub fn truncate(mut self, truncate: bool) -> Self {
        self.truncate = truncate;
        self
    }

    /// Whether reading was requested.
    #[must_use]
    pub fn is_read(&self) -> bool {
        self.read
    }

    /// Whether writing was requested.
    #[must_use]
    pub fn is_write(&self) -> bool {
        self.write
    }

    /// Whether the file may be created.
    #[must_use]
    pub fn is_create(&self) -> bool {
        self.create
    }

    /// Whether the file must be created.
    #[must_use]
    pub fn is_create_new(&self) -> bool {
        self.create_new
    }

    /// Whether the file is truncated on open.
    #[must_use]
    pub fn is_truncate(&self) -> bool {
        self.truncate
    }
}

/// A filesystem namespace: directories, renames, and opening [`File`]s.
pub trait FileSystem: Send + Sync + 'static {
    /// The open-file handle type.
    type File: File;

    /// Opens, or creates according to `options`, the file at `path`.
    fn open(
        &self,
        path: &Path,
        options: OpenOptions,
    ) -> impl Future<Output = io::Result<Self::File>> + Send;

    /// Creates `path` and any missing parents, each with its name on the disk: a loss of power
    /// takes none of them. Succeeds if it already exists.
    fn create_dir_all(&self, path: &Path) -> impl Future<Output = io::Result<()>> + Send;

    /// The names of the entries directly inside `path`, sorted so that iteration order
    /// is deterministic.
    fn read_dir(&self, path: &Path) -> impl Future<Output = io::Result<Vec<PathBuf>>> + Send;

    /// Atomically replaces `to` with `from`. Durable only once
    /// [`sync_dir`](Self::sync_dir) on the parent directory returns.
    fn rename(&self, from: &Path, to: &Path) -> impl Future<Output = io::Result<()>> + Send;

    /// Removes the file at `path`.
    fn remove_file(&self, path: &Path) -> impl Future<Output = io::Result<()>> + Send;

    /// Flushes the directory entries of `path` to stable storage.
    fn sync_dir(&self, path: &Path) -> impl Future<Output = io::Result<()>> + Send;

    /// Makes durable what an earlier process may have left unsynced in the file or in the
    /// directory at `path`. A process that is killed leaves what it wrote in the machine's
    /// memory. The next one reads it there like anything else, though a loss of power still
    /// takes it. Whoever goes by what an earlier process wrote asks this first.
    ///
    /// On a disk it writes what it reads of a file over itself, and syncs: nobody can tell there
    /// whether anything is left, and a system may leave out of a sync what an earlier sync failed
    /// to write. The simulator can tell. Where no killed process left anything the call takes no
    /// time and draws nothing, whatever this process has pending itself.
    // D-275
    fn sync_left_behind(&self, path: &Path) -> impl Future<Output = io::Result<()>> + Send;
}

/// An open file with positional I/O.
pub trait File: Send + Sync + 'static {
    /// Reads up to `len` bytes starting at `offset`. Returns fewer only at end of file.
    fn read_at(&self, offset: u64, len: usize) -> impl Future<Output = io::Result<Bytes>> + Send;

    /// Writes all of `data` starting at `offset`, extending the file if needed. Not
    /// durable until [`sync`](Self::sync) returns.
    fn write_at(&self, offset: u64, data: Bytes) -> impl Future<Output = io::Result<()>> + Send;

    /// The current size in bytes.
    fn size(&self) -> impl Future<Output = io::Result<u64>> + Send;

    /// Truncates, or extends with zeros, to `size` bytes.
    fn set_size(&self, size: u64) -> impl Future<Output = io::Result<()>> + Send;

    /// Flushes data and metadata to stable storage (`fsync`).
    fn sync(&self) -> impl Future<Output = io::Result<()>> + Send;
}
