//! The in-memory filesystem with the SPEC.md §1.3 fault model.
//!
//! Every inode keeps what the running node sees (`visible`), what would survive a
//! crash (`durable`) and the writes issued since the last successful `sync`. A sync
//! makes everything durable with probability `p_durable`, otherwise returns Ok while
//! persisting nothing (lost fsync). At a crash, a random prefix of the pending writes
//! survives and the next write may be torn to a random prefix of itself. Directory
//! entries follow the same rule: creating, removing or renaming a file is visible at
//! once but durable only after [`FileSystem::sync_dir`] on the directory, and at a crash
//! a random prefix of a directory's pending operations survives. A rename is recorded
//! against its destination's directory. Directories themselves are immediately durable.
//! Every operation takes a delay drawn from `FsFaults::latency_min..=latency_max` on
//! the `fs` stream, applied when the delay ends; with the default of zero it applies
//! at the instant it was issued and nothing is drawn. A scenario can give one node
//! another range while the run goes on ([`super::Sim::set_disk_delay`]), and can make the disk
//! refuse one operation with an error ([`SimFs::refuse_next`]). It can also take the disk out of a
//! node that has lost its power, and put one in ([`super::Sim::take_disk`], [`super::Sim::put_disk`]),
//! which is also how a disk is mounted under a process that has nothing on its own.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;

use super::clock::SimSleep;
use super::state::{Shared, State};
use crate::{DirEntryOp, File, FileSystem, NodeId, OpenOptions, TraceEvent};

pub(super) type InodeId = u64;

pub(super) struct Inode {
    /// Last known name, for trace events; the entry may since have been renamed away.
    path: PathBuf,
    visible: Vec<u8>,
    durable: Vec<u8>,
    pending: Vec<PendingOp>,
    /// Whether some of `pending`, or of what the disk gave up, was left by a process that was
    /// killed.
    // D-275
    left_behind: bool,
    /// Whether the disk refused a sync of the file and gave up what that was to cover: it is in
    /// `visible`, and neither in `durable` nor in `pending`.
    // D-275
    gave_up: bool,
}

/// An operation that a disk refuses with an error ([`SimFs::refuse_next`]).
// D-275
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refused {
    /// The creation of a file. There is none afterwards.
    Create,
    /// A write to a file. As many of its bytes as `kept` says are in the file all the same.
    Write {
        /// How many bytes, at most the write's length.
        kept: usize,
    },
    /// A sync of a file. As many of the writes that it was to cover as `kept` says are on the disk
    /// all the same. The disk gives up the others: they are read as before, no later sync puts them
    /// on the disk, and a loss of power takes them. So does an operating system that takes a page
    /// for clean once it has said that it could not write it.
    Sync {
        /// How many writes, the oldest first.
        kept: usize,
    },
    /// A sync of a directory. Its names stay as they were, for a later sync or a loss of power.
    SyncDir,
    /// A listing of a directory. Whoever asked learns none of its names.
    // D-293
    ReadDir,
    /// The removal of a file. It stays, under its name.
    // D-293
    Remove,
    /// A read of a file. Whoever asked gets none of its bytes.
    // D-294
    Read,
}

/// Whether a refusal means the path ([`SimFs::refuse_next`]).
type Means = fn(&Path) -> bool;

/// The error of an operation that the disk refused.
fn refused(what: &str) -> io::Error {
    io::Error::other(format!("the disk refused the {what}"))
}

enum PendingOp {
    Write { offset: u64, data: Bytes },
    Truncate(u64),
}

fn apply(target: &mut Vec<u8>, op: &PendingOp, limit: Option<usize>) {
    match op {
        PendingOp::Write { offset, data } => {
            let data = &data[..limit.unwrap_or(data.len())];
            let start = usize::try_from(*offset).expect("offset exceeds usize");
            if target.len() < start + data.len() {
                target.resize(start + data.len(), 0);
            }
            target[start..start + data.len()].copy_from_slice(data);
        }
        PendingOp::Truncate(size) => {
            target.resize(usize::try_from(*size).expect("size exceeds usize"), 0)
        }
    }
}

/// A directory operation not yet made durable by `sync_dir`.
enum DirOp {
    Link {
        path: PathBuf,
        inode: InodeId,
    },
    Unlink {
        path: PathBuf,
    },
    Rename {
        from: PathBuf,
        to: PathBuf,
        inode: InodeId,
    },
}

impl DirOp {
    fn entry(&self) -> &Path {
        match self {
            DirOp::Link { path, .. } | DirOp::Unlink { path } => path,
            DirOp::Rename { to, .. } => to,
        }
    }

    fn kind(&self) -> DirEntryOp {
        match self {
            DirOp::Link { .. } => DirEntryOp::Link,
            DirOp::Unlink { .. } => DirEntryOp::Unlink,
            DirOp::Rename { .. } => DirEntryOp::Rename,
        }
    }

    fn apply(&self, entries: &mut BTreeMap<PathBuf, InodeId>) {
        match self {
            DirOp::Link { path, inode } => {
                entries.insert(path.clone(), *inode);
            }
            DirOp::Unlink { path } => {
                entries.remove(path);
            }
            DirOp::Rename { from, to, inode } => {
                entries.remove(from);
                entries.insert(to.clone(), *inode);
            }
        }
    }
}

/// Where [`NodeFs::left_behind`] found what a killed process had not synced.
enum LeftBehind {
    InTheFile(InodeId),
    InTheDirectory,
}

fn parent_of(path: &Path) -> PathBuf {
    path.parent().unwrap_or_else(|| Path::new("")).to_path_buf()
}

/// What a loss of power leaves of a node's disk: its directories, its files, and nothing that
/// still waits for a sync. [`super::Sim::take_disk`] takes one out of a node and
/// [`super::Sim::put_disk`] puts one in. A clone is a copy of it as it is now.
///
/// The paths on it stay those of the node that it was taken from. Another node reads what it looks
/// for only where it has the same names for it.
// D-305
#[derive(Clone)]
pub struct Disk {
    dirs: BTreeSet<PathBuf>,
    names: BTreeMap<PathBuf, InodeId>,
    /// Each file's last known name and its bytes, in the order in which the files were made. One
    /// that has no name any more is still here: a loss of power draws for it, so a disk that comes
    /// back whole leaves the draws as they were.
    files: BTreeMap<InodeId, (PathBuf, Vec<u8>)>,
}

impl Disk {
    /// A disk with nothing on it: a new one, or what a node finds where none is mounted.
    #[must_use]
    pub fn empty() -> Self {
        Self {
            dirs: BTreeSet::from([PathBuf::new(), PathBuf::from("/")]),
            names: BTreeMap::new(),
            files: BTreeMap::new(),
        }
    }

    /// Takes the directory `to` away with everything in it, and gives its name to `from`: what a
    /// person does to the disk of a node that is off. A process has no way to do it, since a rename
    /// of a directory is not modelled there.
    ///
    /// # Panics
    ///
    /// If one of the two lies in the other, or if there is no directory `from`.
    // D-309
    pub fn move_dir(&mut self, from: &Path, to: &Path) {
        let apart = !from.starts_with(to) && !to.starts_with(from);
        assert!(apart, "{from:?} and {to:?} lie in one another");
        assert!(self.dirs.contains(from), "there is no directory {from:?}");
        let moved = |path: &Path| match path.strip_prefix(from) {
            Ok(rest) => to.components().chain(rest.components()).collect(),
            Err(_) => path.to_path_buf(),
        };
        self.dirs.retain(|path| !path.starts_with(to));
        self.dirs = self.dirs.iter().map(|path| moved(path)).collect();
        self.names.retain(|path, _| !path.starts_with(to));
        let names = self.names.iter();
        self.names = names.map(|(path, file)| (moved(path), *file)).collect();
        for (path, _) in self.files.values_mut() {
            *path = moved(path);
        }
    }

    /// How many files have a name on it.
    pub(super) fn files(&self) -> usize {
        self.names.len()
    }
}

impl std::fmt::Debug for Disk {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Disk")
            .field("files", &self.files())
            .finish_non_exhaustive()
    }
}

/// One node's disk, and what a scenario has set for its node.
pub(super) struct NodeFs {
    dirs: BTreeSet<PathBuf>,
    /// The namespace the running node sees.
    entries: BTreeMap<PathBuf, InodeId>,
    /// The namespace that survives a crash.
    durable_entries: BTreeMap<PathBuf, InodeId>,
    /// Per directory, the operations since its last `sync_dir`.
    pending_dirs: BTreeMap<PathBuf, Vec<DirOp>>,
    /// The directories where some of these were left by a process that was killed.
    // D-275
    left_behind: BTreeSet<PathBuf>,
    inodes: BTreeMap<InodeId, Inode>,
    next_inode: InodeId,
    /// Moves whenever `durable_entries` may have changed: a `sync_dir` that made an
    /// operation durable, a crash, and a disk that is taken out or put in. A harness
    /// watching the durable namespace reads it again only when this has moved. So it is
    /// the node's and not the disk's, and only ever goes up.
    // PROPOSED(D-052): the harness's watch of the durable namespace reads a version first.
    // D-305
    durable_version: u64,
    /// Each open file of the node holds one more of these, so their number says how many are open.
    /// It is the node's and not the disk's. A process goes on with a file that it has open also
    /// under a mount, and here the old disk is gone then: so none may be open.
    // D-306
    handles: Arc<()>,
    /// The least and the most time an operation takes, once a scenario has set them for this
    /// node ([`super::Sim::set_disk_delay`]); the run's configuration says until then.
    // D-215
    pub(super) delay: Option<(Duration, Duration)>,
    /// To which files a write is slow, and the least time it takes ([`super::Sim::slow_writes`]).
    // D-331
    pub(super) slow_writes: Option<(Means, Duration)>,
    /// The operation that the disk refuses next, and which paths it means.
    // D-275
    refuses: Option<(Refused, Means)>,
    /// How many operations the disk still does before it refuses one, whatever that is, and with
    /// an error of which kind.
    // D-304
    refuses_after: Option<(u64, io::ErrorKind)>,
    /// What it refused then.
    // D-304
    refused: Option<String>,
}

fn not_found() -> io::Error {
    io::Error::new(io::ErrorKind::NotFound, "no such file or directory")
}

impl NodeFs {
    pub(super) fn new() -> Self {
        Self {
            dirs: Disk::empty().dirs,
            entries: BTreeMap::new(),
            durable_entries: BTreeMap::new(),
            pending_dirs: BTreeMap::new(),
            left_behind: BTreeSet::new(),
            inodes: BTreeMap::new(),
            next_inode: 1,
            handles: Arc::new(()),
            durable_version: 0,
            delay: None,
            slow_writes: None,
            refuses: None,
            refuses_after: None,
            refused: None,
        }
    }

    /// Takes the disk out and leaves an empty one. Nothing on it may still wait for a sync.
    // D-305
    pub(super) fn take_disk(&mut self) -> Disk {
        let files = std::mem::take(&mut self.inodes).into_iter();
        let disk = Disk {
            dirs: std::mem::take(&mut self.dirs),
            names: std::mem::take(&mut self.durable_entries),
            files: files.map(|(id, f)| (id, (f.path, f.durable))).collect(),
        };
        self.put_disk(Disk::empty());
        disk
    }

    /// What of this disk could still reach one that took its place under a process that runs.
    /// `None` where nothing could: it is like the empty directory that a disk is mounted over.
    /// Directories do not count, since they hold nothing.
    // D-306
    fn in_use(&self) -> Option<&'static str> {
        let names = self.pending_dirs.values().any(|ops| !ops.is_empty());
        let bytes = self.inodes.values().any(|file| !file.pending.is_empty());
        if !self.entries.is_empty() || !self.durable_entries.is_empty() {
            Some("has a file")
        } else if names || bytes {
            Some("has a change that waits for a sync")
        } else if Arc::strong_count(&self.handles) > 1 {
            Some("has a file without a name that is still open")
        } else {
            None
        }
    }

    /// Puts `disk` in, and nothing of the one before stays. What a scenario has set for the node
    /// (a delay, a refusal that has not come yet) does.
    ///
    /// Each file on it gets a new number, in the order of the old ones, which is the order that a
    /// loss of power draws in. A node's numbers only rise. So a file that is made later takes the
    /// place of none that came with the disk, and one that is still open from before, whose number
    /// was given long ago, names none on it.
    // D-305
    pub(super) fn put_disk(&mut self, disk: Disk) {
        self.dirs = disk.dirs;
        self.pending_dirs.clear();
        self.left_behind.clear();
        self.inodes.clear();
        let mut numbers = BTreeMap::new();
        for (old, (path, bytes)) in disk.files {
            let inode = Inode {
                path,
                visible: bytes.clone(),
                durable: bytes,
                pending: Vec::new(),
                left_behind: false,
                gave_up: false,
            };
            numbers.insert(old, self.next_inode);
            self.inodes.insert(self.next_inode, inode);
            self.next_inode += 1;
        }
        let names = disk.names.into_iter();
        self.durable_entries = names.map(|(path, old)| (path, numbers[&old])).collect();
        self.entries.clone_from(&self.durable_entries);
        self.durable_version += 1;
    }

    fn parent_exists(&self, path: &Path) -> bool {
        self.dirs
            .contains(path.parent().unwrap_or_else(|| Path::new("")))
    }

    fn open(&mut self, path: &Path, options: OpenOptions) -> io::Result<InodeId> {
        let wants_create = options.is_create() || options.is_create_new();
        if (wants_create || options.is_truncate()) && !options.is_write() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "create/truncate require write",
            ));
        }
        if self.dirs.contains(path) {
            return Err(io::Error::new(
                io::ErrorKind::IsADirectory,
                "is a directory",
            ));
        }
        if let Some(&id) = self.entries.get(path) {
            if options.is_create_new() {
                return Err(io::Error::new(io::ErrorKind::AlreadyExists, "file exists"));
            }
            if options.is_truncate() {
                let inode = self.inodes.get_mut(&id).expect("entry without inode");
                inode.visible.clear();
                inode.pending.push(PendingOp::Truncate(0));
            }
            return Ok(id);
        }
        if !wants_create {
            return Err(not_found());
        }
        if !self.parent_exists(path) {
            return Err(not_found());
        }
        if self.refuses_now(Refused::Create, path) {
            return Err(refused("creation"));
        }
        let id = self.next_inode;
        self.next_inode += 1;
        self.inodes.insert(
            id,
            Inode {
                path: path.to_path_buf(),
                visible: Vec::new(),
                durable: Vec::new(),
                pending: Vec::new(),
                left_behind: false,
                gave_up: false,
            },
        );
        self.entries.insert(path.to_path_buf(), id);
        self.pending_dirs
            .entry(parent_of(path))
            .or_default()
            .push(DirOp::Link {
                path: path.to_path_buf(),
                inode: id,
            });
        Ok(id)
    }

    fn create_dir_all(&mut self, path: &Path) -> io::Result<()> {
        if self.entries.contains_key(path) {
            return Err(io::Error::new(io::ErrorKind::AlreadyExists, "file exists"));
        }
        for ancestor in path.ancestors() {
            self.dirs.insert(ancestor.to_path_buf());
        }
        Ok(())
    }

    fn read_dir(&mut self, path: &Path) -> io::Result<Vec<PathBuf>> {
        if !self.dirs.contains(path) {
            return Err(not_found());
        }
        if self.refuses_now(Refused::ReadDir, path) {
            return Err(refused("listing"));
        }
        let children = self.entries.keys().chain(self.dirs.iter());
        let mut names: Vec<PathBuf> = children
            .filter(|p| p.parent() == Some(path) && p.as_path() != path)
            .filter_map(|p| p.file_name().map(PathBuf::from))
            .collect();
        names.sort();
        names.dedup();
        Ok(names)
    }

    fn rename(&mut self, from: &Path, to: &Path) -> io::Result<()> {
        if self.dirs.contains(from) {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "directory rename is not modelled",
            ));
        }
        let id = *self.entries.get(from).ok_or_else(not_found)?;
        if !self.parent_exists(to) || self.dirs.contains(to) {
            return Err(not_found());
        }
        self.entries.remove(from);
        self.entries.insert(to.to_path_buf(), id);
        if let Some(inode) = self.inodes.get_mut(&id) {
            inode.path = to.to_path_buf();
        }
        self.pending_dirs
            .entry(parent_of(to))
            .or_default()
            .push(DirOp::Rename {
                from: from.to_path_buf(),
                to: to.to_path_buf(),
                inode: id,
            });
        Ok(())
    }

    fn remove_file(&mut self, path: &Path) -> io::Result<()> {
        if self.dirs.contains(path) {
            return Err(io::Error::new(
                io::ErrorKind::IsADirectory,
                "is a directory",
            ));
        }
        if !self.entries.contains_key(path) {
            return Err(not_found());
        }
        if self.refuses_now(Refused::Remove, path) {
            return Err(refused("removal"));
        }
        self.entries.remove(path);
        self.pending_dirs
            .entry(parent_of(path))
            .or_default()
            .push(DirOp::Unlink {
                path: path.to_path_buf(),
            });
        Ok(())
    }

    /// Makes every pending operation on `path`'s entries durable.
    fn sync_dir(&mut self, path: &Path) -> io::Result<()> {
        if !self.dirs.contains(path) {
            return Err(not_found());
        }
        if self.refuses_now(Refused::SyncDir, path) {
            return Err(refused("sync of the directory"));
        }
        self.left_behind.remove(path);
        let ops = self.pending_dirs.remove(path).unwrap_or_default();
        if !ops.is_empty() {
            // PROPOSED(D-052): the harness's watch of the durable namespace reads a version first.
            self.durable_version += 1;
        }
        for op in ops {
            op.apply(&mut self.durable_entries);
        }
        Ok(())
    }

    /// A process was killed: whatever is pending now is what it left to the next one.
    // D-275
    pub(super) fn leave_behind(&mut self) {
        for inode in self.inodes.values_mut() {
            inode.left_behind = inode.gave_up || !inode.pending.is_empty();
        }
        let pending = self.pending_dirs.iter().filter(|(_, ops)| !ops.is_empty());
        self.left_behind = pending.map(|(dir, _)| dir.clone()).collect();
    }

    /// Where a killed process left something in the file or the directory at `path`, if it did.
    /// What the running process has pending itself does not count.
    // D-275
    fn left_behind(&self, path: &Path) -> io::Result<Option<LeftBehind>> {
        if self.dirs.contains(path) {
            let left = self.left_behind.contains(path);
            return Ok(left.then_some(LeftBehind::InTheDirectory));
        }
        let id = *self.entries.get(path).ok_or_else(not_found)?;
        let left = self.inode(id)?.left_behind;
        Ok(left.then_some(LeftBehind::InTheFile(id)))
    }

    /// Counts one operation, and refuses it where [`SimFs::refuse_after`] asked for that. Nothing of
    /// it has taken place then.
    // D-304
    fn count(&mut self, what: &str, path: &Path) -> io::Result<()> {
        let Some((skip, kind)) = self.refuses_after else {
            return Ok(());
        };
        if skip > 0 {
            self.refuses_after = Some((skip - 1, kind));
            return Ok(());
        }
        self.refuses_after = None;
        let refused = format!("{what} of {}", path.display());
        let error = io::Error::new(kind, format!("the disk refused the {refused}"));
        self.refused = Some(refused);
        Err(error)
    }

    /// [`count`](Self::count) for an operation on an open file.
    // D-304
    fn count_on(&mut self, what: &str, inode: InodeId) -> io::Result<()> {
        if self.refuses_after.is_none() {
            return Ok(());
        }
        let path = self.inode(inode)?.path.clone();
        self.count(what, &path)
    }

    /// Whether the disk refuses `asked` at `path`. It does so once.
    // D-275
    fn refuses_now(&mut self, asked: Refused, path: &Path) -> bool {
        let refuses = |(next, means): &mut (Refused, Means)| *next == asked && means(path);
        self.refuses.take_if(refuses).is_some()
    }

    /// How much the disk keeps of the operation on an open file that it refuses now. `of` says
    /// so for the kind that is asked for.
    // D-275
    fn refused_of(&mut self, id: InodeId, of: fn(Refused) -> Option<usize>) -> Option<usize> {
        let (next, means) = self.refuses?;
        let kept = of(next).filter(|_| self.inode(id).is_ok_and(|inode| means(&inode.path)))?;
        self.refuses = None;
        Some(kept)
    }

    fn write(&mut self, id: InodeId, offset: u64, data: Bytes) -> io::Result<()> {
        let kept = self.refused_of(id, |next| match next {
            Refused::Write { kept } => Some(kept),
            _ => None,
        });
        let kept = kept.map(|kept| kept.min(data.len()));
        let data = data.slice(..kept.unwrap_or(data.len()));
        let inode = self.inode_mut(id)?;
        if kept != Some(0) {
            let op = PendingOp::Write { offset, data };
            apply(&mut inode.visible, &op, None);
            inode.pending.push(op);
        }
        kept.map_or(Ok(()), |_| Err(refused("write")))
    }

    /// Writes what is read of a file over itself, if the disk gave up some of it, so that a sync
    /// covers it again.
    // D-275
    fn write_again(&mut self, id: InodeId) -> io::Result<()> {
        let inode = self.inode_mut(id)?;
        if std::mem::take(&mut inode.gave_up) {
            inode.pending = vec![PendingOp::Write {
                offset: 0,
                data: Bytes::copy_from_slice(&inode.visible),
            }];
        }
        Ok(())
    }

    fn inode(&self, id: InodeId) -> io::Result<&Inode> {
        self.inodes.get(&id).ok_or_else(not_found)
    }

    fn inode_mut(&mut self, id: InodeId) -> io::Result<&mut Inode> {
        self.inodes.get_mut(&id).ok_or_else(not_found)
    }
}

impl State {
    pub(super) fn node_fs(&mut self, node: NodeId) -> &mut NodeFs {
        self.fs.entry(node).or_insert_with(NodeFs::new)
    }

    /// The disk of a node that has lost its power and has run nothing since.
    // D-305
    pub(super) fn node_without_power(&mut self, node: NodeId) -> &mut NodeFs {
        assert!(self.nodes.contains_key(&node), "unknown node {node}");
        assert!(
            self.without_power.contains(&node),
            "the disk of {node} can be taken or put only after a crash and before the next start: \
             until then something on it may wait for a sync"
        );
        self.node_fs(node)
    }

    /// The disk of a node that another one can take the place of: the node has lost its power and
    /// has run nothing since, or nothing of what it has could reach the other one.
    // D-306
    pub(super) fn node_for_a_disk(&mut self, node: NodeId) -> &mut NodeFs {
        assert!(self.nodes.contains_key(&node), "unknown node {node}");
        let powered = !self.without_power.contains(&node);
        let fs = self.node_fs(node);
        let in_use = fs.in_use().filter(|_| powered);
        assert!(
            in_use.is_none(),
            "a disk can be put into {node} only after a crash and before the next start, or over \
             one that is like an empty directory: the one that it has {}",
            in_use.unwrap_or_default()
        );
        fs
    }

    /// The timer an operation that `node` issues now waits on, if its operations take time.
    fn io_delay(&mut self, node: NodeId, shared: &Arc<Shared>) -> Option<SimSleep> {
        let configured = (self.config.fs.latency_min, self.config.fs.latency_max);
        let set = self.fs.get(&node).and_then(|fs| fs.delay);
        let (min, max) = set.unwrap_or(configured);
        if max.is_zero() {
            return None;
        }
        let span = max.saturating_sub(min).as_nanos() as u64;
        let extra = self.fs_stream.below(span + 1);
        let at = self.now + min + Duration::from_nanos(extra);
        Some(SimSleep::new(shared.clone(), at))
    }

    fn fs_sync(&mut self, node: NodeId, inode: InodeId) -> io::Result<()> {
        let fs = self.node_fs(node);
        let kept = fs.refused_of(inode, |next| match next {
            Refused::Sync { kept } => Some(kept),
            _ => None,
        });
        if let Some(kept) = kept {
            let ino = fs.inode_mut(inode)?;
            for op in std::mem::take(&mut ino.pending).iter().take(kept) {
                apply(&mut ino.durable, op, None);
            }
            ino.gave_up = ino.durable != ino.visible;
            return Err(refused("sync"));
        }
        let p_durable = self.config.fs.p_durable;
        let durable = self.fs_stream.chance(p_durable);
        let ino = self.node_fs(node).inode_mut(inode)?;
        if durable {
            if ino.gave_up {
                for op in &std::mem::take(&mut ino.pending) {
                    apply(&mut ino.durable, op, None);
                }
            } else {
                ino.durable.clone_from(&ino.visible);
                ino.pending.clear();
            }
            ino.left_behind = false;
            Ok(())
        } else {
            let path = ino.path.clone();
            self.record(Some(node), TraceEvent::FsyncLost { path });
            Ok(())
        }
    }

    /// The §1.3 crash model: for every inode a random prefix of its pending writes
    /// survives in full, the next one may survive as a torn prefix, and the rest are
    /// gone. Then, with `p_bitrot` per block, one bit of the block flips on disk. What
    /// the node sees afterwards is exactly what is durable.
    pub(super) fn apply_crash_faults(&mut self, node: NodeId) {
        let mut events = Vec::new();
        let (p_bitrot, block_size) = (self.config.fs.p_bitrot, self.config.fs.block_size);
        let rng = &mut self.fs_stream;
        if let Some(fs) = self.fs.get_mut(&node) {
            for inode in fs.inodes.values_mut() {
                let pending = std::mem::take(&mut inode.pending);
                inode.left_behind = false;
                inode.gave_up = false;
                let keep = usize::try_from(rng.below(pending.len() as u64 + 1)).unwrap_or(0);
                for op in &pending[..keep] {
                    apply(&mut inode.durable, op, None);
                }
                if let Some(PendingOp::Write { offset, data }) = pending.get(keep) {
                    let kept = usize::try_from(rng.below(data.len() as u64 + 1)).unwrap_or(0);
                    if kept > 0 {
                        apply(&mut inode.durable, &pending[keep], Some(kept));
                    }
                    if kept > 0 && kept < data.len() {
                        events.push(TraceEvent::WriteTorn {
                            path: inode.path.clone(),
                            offset: *offset,
                            written: data.len(),
                            kept,
                        });
                    }
                }
                // Bit rot, block by block. `chance(0.0)` draws nothing, so runs without
                // bit rot configured keep their traces.
                let len = inode.durable.len() as u64;
                let blocks = len.div_ceil(block_size);
                for block in 0..blocks {
                    if !rng.chance(p_bitrot) {
                        continue;
                    }
                    let start = block * block_size;
                    let span = (len - start).min(block_size);
                    let offset = start + rng.below(span);
                    let bit = u8::try_from(rng.below(8)).expect("0..8 fits u8");
                    let index = usize::try_from(offset).expect("offset fits usize");
                    inode.durable[index] ^= 1 << bit;
                    events.push(TraceEvent::BlockRotted {
                        path: inode.path.clone(),
                        block,
                        offset,
                        bit,
                    });
                }
                inode.visible.clone_from(&inode.durable);
            }
            fs.apply_crash_to_directories(rng, &mut events);
        }
        for event in events {
            self.record(Some(node), event);
        }
    }
}

/// One node's view of the simulated disk.
#[derive(Clone)]
pub struct SimFs {
    pub(super) shared: Arc<Shared>,
    pub(super) node: NodeId,
}

impl std::fmt::Debug for SimFs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SimFs")
            .field("node", &self.node)
            .finish_non_exhaustive()
    }
}

impl SimFs {
    /// The disk refuses, once, the next operation of the kind `next` on a path that `means` picks,
    /// and says so to whoever asked. It does the rest as before. The run draws nothing for it, and
    /// a second call takes the place of a refusal that has not come yet.
    // D-275
    pub fn refuse_next(&self, next: Refused, means: Means) {
        self.shared.lock().node_fs(self.node).refuses = Some((next, means));
    }

    /// Whether the refusal that [`refuse_next`](Self::refuse_next) asked for has not come yet.
    // D-275
    #[must_use]
    pub fn refusal_is_due(&self) -> bool {
        self.shared.lock().node_fs(self.node).refuses.is_some()
    }

    /// The disk does `skip` more operations and refuses the next one, once, whatever it is and
    /// whichever file it is on, with an error of `kind`: an opening, the question for a size, a read,
    /// a write, a sync, a cut, a listing, a rename, a removal. Nothing of it takes place, and a
    /// refused sync gives up what it was to cover, as [`Refused::Sync`] has it, with that one's
    /// error. So a test can refuse each operation of a course in turn without a list of them. The
    /// run draws nothing for it.
    // D-304
    pub fn refuse_after(&self, skip: u64, kind: io::ErrorKind) {
        let mut st = self.shared.lock();
        let fs = st.node_fs(self.node);
        fs.refuses_after = Some((skip, kind));
        fs.refused = None;
    }

    /// What the disk refused for [`refuse_after`](Self::refuse_after): the operation and its path.
    /// None while it has not come to it. It refuses nothing for that call any more afterwards.
    // D-304
    #[must_use]
    pub fn refused(&self) -> Option<String> {
        let mut st = self.shared.lock();
        let fs = st.node_fs(self.node);
        fs.refuses_after = None;
        fs.refused.clone()
    }

    /// Runs `f`, which is the operation `what` on `path`, on the node's disk after the operation's
    /// delay, if any.
    fn with<T: Send + 'static>(
        &self,
        what: &'static str,
        path: &Path,
        f: impl FnOnce(&mut NodeFs, &Path) -> io::Result<T> + Send + 'static,
    ) -> impl Future<Output = io::Result<T>> + Send {
        let delay = self.shared.lock().io_delay(self.node, &self.shared);
        let (shared, node, path) = (self.shared.clone(), self.node, path.to_path_buf());
        async move {
            if let Some(sleep) = delay {
                sleep.await;
            }
            let mut st = shared.lock();
            let fs = st.node_fs(node);
            fs.count(what, &path)?;
            f(fs, &path)
        }
    }
}

impl FileSystem for SimFs {
    type File = SimFile;

    fn open(
        &self,
        path: &Path,
        options: OpenOptions,
    ) -> impl Future<Output = io::Result<SimFile>> + Send {
        let (shared, node) = (self.shared.clone(), self.node);
        let opened = self.with("opening", path, move |fs, path| {
            let inode = fs.open(path, options)?;
            Ok((inode, fs.handles.clone()))
        });
        async move {
            opened.await.map(|(inode, handle)| SimFile {
                shared,
                node,
                inode,
                _handle: handle,
                readable: options.is_read(),
                writable: options.is_write(),
            })
        }
    }

    fn create_dir_all(&self, path: &Path) -> impl Future<Output = io::Result<()>> + Send {
        self.with("creation", path, |fs, path| fs.create_dir_all(path))
    }

    fn read_dir(&self, path: &Path) -> impl Future<Output = io::Result<Vec<PathBuf>>> + Send {
        self.with("listing", path, |fs, path| fs.read_dir(path))
    }

    fn rename(&self, from: &Path, to: &Path) -> impl Future<Output = io::Result<()>> + Send {
        let to = to.to_path_buf();
        self.with("renaming", from, move |fs, from| fs.rename(from, &to))
    }

    fn remove_file(&self, path: &Path) -> impl Future<Output = io::Result<()>> + Send {
        self.with("removal", path, |fs, path| fs.remove_file(path))
    }

    fn sync_dir(&self, path: &Path) -> impl Future<Output = io::Result<()>> + Send {
        self.with("sync", path, |fs, path| fs.sync_dir(path))
    }

    /// A look, which is no operation of the disk, and a sync only where a killed process left
    /// something ([`super::Sim::kill`]). What this process has pending itself, a sync that the
    /// disk lied about among it, stays as it is. So a run without a kill cannot tell that this
    /// was called. What the disk gave up is written again first, as on a disk everything is.
    // D-275
    fn sync_left_behind(&self, path: &Path) -> impl Future<Output = io::Result<()>> + Send {
        let (path, fs) = (path.to_path_buf(), self.clone());
        async move {
            let left = fs.shared.lock().node_fs(fs.node).left_behind(&path)?;
            match left {
                None => Ok(()),
                Some(LeftBehind::InTheDirectory) => fs.sync_dir(&path).await,
                Some(LeftBehind::InTheFile(inode)) => {
                    let handle = {
                        let mut st = fs.shared.lock();
                        let disk = st.node_fs(fs.node);
                        disk.write_again(inode)?;
                        disk.handles.clone()
                    };
                    let file = SimFile {
                        shared: fs.shared,
                        node: fs.node,
                        inode,
                        _handle: handle,
                        readable: false,
                        writable: false,
                    };
                    file.sync().await
                }
            }
        }
    }
}

/// An open file on the simulated disk. Clones share the inode.
#[derive(Clone)]
pub struct SimFile {
    shared: Arc<Shared>,
    node: NodeId,
    inode: InodeId,
    /// Counts this handle among the node's (`NodeFs::handles`) for as long as it is there.
    // D-306
    _handle: Arc<()>,
    readable: bool,
    writable: bool,
}

impl std::fmt::Debug for SimFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SimFile")
            .field("node", &self.node)
            .field("inode", &self.inode)
            .finish_non_exhaustive()
    }
}

fn denied(what: &str) -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        format!("file not opened for {what}"),
    )
}

impl SimFile {
    /// Runs `f`, which is the operation `what` on this file, on the node's disk after the
    /// operation's delay, if any.
    fn with_disk<T: Send + 'static>(
        &self,
        what: &'static str,
        f: impl FnOnce(&mut NodeFs) -> io::Result<T> + Send + 'static,
    ) -> impl Future<Output = io::Result<T>> + Send {
        let delay = self.shared.lock().io_delay(self.node, &self.shared);
        let (shared, node, inode) = (self.shared.clone(), self.node, self.inode);
        async move {
            if let Some(sleep) = delay {
                sleep.await;
            }
            let mut st = shared.lock();
            let fs = st.node_fs(node);
            fs.count_on(what, inode)?;
            f(fs)
        }
    }

    /// The timer that a write to this file waits on beside its operation's own, where a scenario has
    /// made such writes slow.
    // D-331
    fn slower_write(&self) -> Option<SimSleep> {
        let st = self.shared.lock();
        let fs = st.fs.get(&self.node)?;
        let (means, least) = fs.slow_writes?;
        let slow = fs.inode(self.inode).is_ok_and(|inode| means(&inode.path));
        slow.then(|| SimSleep::new(self.shared.clone(), st.now + least))
    }

    /// Runs `f` on the inode after the operation's delay, if any.
    fn with<T: Send + 'static>(
        &self,
        what: &'static str,
        f: impl FnOnce(&mut Inode) -> T + Send + 'static,
    ) -> impl Future<Output = io::Result<T>> + Send {
        let inode = self.inode;
        self.with_disk(what, move |fs| fs.inode_mut(inode).map(f))
    }
}

impl File for SimFile {
    fn read_at(&self, offset: u64, len: usize) -> impl Future<Output = io::Result<Bytes>> + Send {
        let readable = self.readable;
        let inode = self.inode;
        let read = self.with_disk("read", move |fs| {
            let asked = |next| (next == Refused::Read).then_some(0);
            if fs.refused_of(inode, asked).is_some() {
                return Err(refused("read"));
            }
            let inode = fs.inode_mut(inode)?;
            let start = usize::try_from(offset)
                .unwrap_or(usize::MAX)
                .min(inode.visible.len());
            let end = start.saturating_add(len).min(inode.visible.len());
            Ok(Bytes::copy_from_slice(&inode.visible[start..end]))
        });
        async move {
            if !readable {
                return Err(denied("reading"));
            }
            read.await
        }
    }

    fn write_at(&self, offset: u64, data: Bytes) -> impl Future<Output = io::Result<()>> + Send {
        let (writable, inode) = (self.writable, self.inode);
        // D-331: a disk that is slow for the writes to some of its files.
        let slower = self.slower_write();
        let write = self.with_disk("write", move |fs| fs.write(inode, offset, data));
        async move {
            if !writable {
                return Err(denied("writing"));
            }
            if let Some(sleep) = slower {
                sleep.await;
            }
            write.await
        }
    }

    fn size(&self) -> impl Future<Output = io::Result<u64>> + Send {
        self.with("size", |inode| inode.visible.len() as u64)
    }

    fn set_size(&self, size: u64) -> impl Future<Output = io::Result<()>> + Send {
        let writable = self.writable;
        let truncate = self.with("cut", move |inode| {
            let op = PendingOp::Truncate(size);
            apply(&mut inode.visible, &op, None);
            inode.pending.push(op);
        });
        async move {
            if !writable {
                return Err(denied("writing"));
            }
            truncate.await
        }
    }

    fn sync(&self) -> impl Future<Output = io::Result<()>> + Send {
        let delay = self.shared.lock().io_delay(self.node, &self.shared);
        let (shared, node, inode) = (self.shared.clone(), self.node, self.inode);
        async move {
            if let Some(sleep) = delay {
                sleep.await;
            }
            let mut st = shared.lock();
            let fs = st.node_fs(node);
            // D-304: refused like any other sync, so that what it was to cover is given up.
            if fs.inode(inode).is_ok() && fs.count_on("sync", inode).is_err() {
                fs.refuses = Some((Refused::Sync { kept: 0 }, |_| true));
            }
            st.fs_sync(node, inode)
        }
    }
}

impl NodeFs {
    /// For tests and the harness: what is on disk for `path` right now, in the durable
    /// namespace.
    pub(super) fn durable_contents(&self, path: &Path) -> Option<&[u8]> {
        let id = self.durable_entries.get(path)?;
        self.inode(*id).ok().map(|inode| inode.durable.as_slice())
    }

    /// For tests and the harness: how many operations on the file at `path` no sync has covered.
    // D-275
    pub(super) fn unsynced(&self, path: &Path) -> usize {
        let inode = self.entries.get(path).and_then(|id| self.inodes.get(id));
        inode.map_or(0, |inode| inode.pending.len())
    }

    /// For tests and the harness: the file names in directory `dir` right now, in
    /// the durable namespace — the entries a crash right now would keep.
    // D-041: the crash-safe adoption and the store identity marker.
    pub(super) fn durable_names(&self, dir: &Path) -> Vec<PathBuf> {
        self.durable_entries
            .keys()
            .filter(|path| path.parent() == Some(dir))
            .filter_map(|path| path.file_name().map(PathBuf::from))
            .collect()
    }

    /// For the harness: a number that moves whenever the durable namespace may have
    /// changed, so a watch of [`durable_names`](Self::durable_names) can skip the
    /// looks at which it cannot have.
    // PROPOSED(D-052): the harness's watch of the durable namespace reads a version first.
    pub(super) fn durable_version(&self) -> u64 {
        self.durable_version
    }

    /// The §1.3 directory-entry loss model: per directory, a random prefix of the
    /// operations since its last `sync_dir` survives; the rest are reported and gone.
    /// Afterwards the node sees exactly the durable namespace.
    fn apply_crash_to_directories(
        &mut self,
        rng: &mut moirae_sched::Pcg32,
        events: &mut Vec<TraceEvent>,
    ) {
        // PROPOSED(D-052): the harness's watch of the durable namespace reads a version first.
        self.durable_version += 1;
        let pending = std::mem::take(&mut self.pending_dirs);
        self.left_behind.clear();
        for (dir, ops) in pending {
            let keep = usize::try_from(rng.below(ops.len() as u64 + 1)).unwrap_or(0);
            for (i, op) in ops.iter().enumerate() {
                if i < keep {
                    op.apply(&mut self.durable_entries);
                } else {
                    events.push(TraceEvent::DirectoryEntryLost {
                        dir: dir.clone(),
                        entry: op.entry().to_path_buf(),
                        op: op.kind(),
                    });
                }
            }
        }
        self.entries.clone_from(&self.durable_entries);
    }
}
