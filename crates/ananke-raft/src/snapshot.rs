//! Checkpoints as snapshots, chunked both ways (RAFT.md §1, §3).
//!
//! A snapshot is an [`Engine::checkpoint`](ananke_storage::Engine::checkpoint) of
//! the state machine's store at an applied index, with its identity, the index,
//! term and configuration, written into the live store's `<prefix> / 3 / snapshot`
//! key *before* the checkpoint is taken, so the checkpoint's copy carries it before
//! the checkpoint's own `CURRENT` (D-024). The checkpoint's own format record
//! follows its `CURRENT`, and a checkpoint is complete only with both, so no
//! stream carries a store whose version nothing says (PROPOSED D-060). [`take`]
//! is that sequence; the `apply` task
//! runs it between applies, so the recorded index is exactly the index the
//! checkpoint captures — the apply task is the only writer of user state and it is
//! busy checkpointing (D-036).
//!
//! Streaming is `InstallSnapshot` chunks of at most `snapshot_chunk` bytes, each
//! naming its file, the offset the data starts at and the file's total size, files
//! in the order the checkpoint directory lists them. [`Sender`] is the leader's
//! bookkeeping: one chunk outstanding, the receiver's acknowledgement naming the
//! next byte it wants, so a resend after loss resumes from the last acknowledged
//! offset of the last file rather than from zero (RAFT.md §1). Each chunk has a
//! number, and an acknowledgement names the number of the chunk that it answers, so
//! the stream makes one step for one answer, and none for a copy of it or for an old
//! one ([`Sender::asks`], D-NNN). [`Assembler`] is the
//! receiver's: chunks land in the staging directory, a well-known path under the
//! server's data directory, and the streamed `CURRENT` is held aside in memory so
//! the staging directory is never a complete store while the stream runs. The
//! format record is streamed first and checked before any table is opened, so a
//! leader in another format is refused unread and a staged install always carries
//! its version before its `CURRENT` (D-059, PROPOSED D-060).
//!
//! Installing is [`Assembler::finish`]: the staged tables verified with the
//! engine's own checks, then one repair table and a new manifest written with the
//! receiver's own hard state, the snapshot record, the applied index, the kept log
//! tail, the configuration key consistent with both (RAFT.md §3, D-029) and
//! tombstones for the leader's log keys — and only then the staged
//! `CURRENT`, named last the way every store switch is (D-024). A crash before
//! that `CURRENT` leaves an incomplete staging directory the next open sweeps
//! away; a crash after it leaves a complete install [`adopt_staged`] finishes.
//! [`Variant::SnapshotWithoutCurrentLast`] writes the streamed `CURRENT` into the
//! staging directory the moment it arrives instead: a crash mid-install then
//! leaves a complete-looking store carrying the *leader's* tenant 0, a state this
//! server never held, which state machine safety reports after the restart
//! (RAFT.md §5).
//!
//! [`adopt_staged`] is the switch, run at every server start before the engine
//! opens: a staging directory with a valid `CURRENT` wins over the old store. The
//! staged tables and manifest are copied into the store directory first, under
//! numbers above everything already there so no copy lands on a file the old
//! store still needs, each synced and the directory synced; then `CURRENT` is
//! switched to the copied manifest, tmp-and-rename, the commit point of every
//! store switch; only then are the old store's files removed, and last the
//! staging directory's own `CURRENT` — so until the switch is durable the old
//! store is whole and opens, a crash anywhere before the staging `CURRENT` is
//! gone re-runs the adoption on the same staged bytes (earlier copies become
//! orphans the engine's open removes), and no directory rename is needed, which
//! the fault model does not have (D-024, D-038, D-041). A
//! staging directory with no `CURRENT` at all is an install that never finished
//! and is swept; one whose `CURRENT` exists but does not parse is damage, refused
//! with [`LostState`] and never swept, since the staged store may be the only
//! copy of a state the leader has compacted past — and the assembler's own
//! sweep ([`Assembler::abandon`]) leaves a `CURRENT` alone for the same reason,
//! so a start during the re-seed that follows a refusal refuses again rather
//! than opening the old store the acknowledged install superseded.
//! [`Variant::AdoptionAsBuilt`] is the adoption as it was built under D-038: the
//! old store removed first and the copies synced after, and a damaged staging
//! `CURRENT` swept as debris — the nightly's seed 6325, where a crash inside the
//! copy rotted the staging `CURRENT` and the server came back on a fresh store.
//!
//! Every take is a *version*: it goes to its own directory, [`version_dir`],
//! `snap-<index>-<take>`, numbered by the store's take counter, which the record
//! carries (D-043). A stream pins the version it opened for its whole
//! life — a resend after loss resumes on it, and a newer take, at the same index
//! or a later one, never touches it. [`find_version`] is what a stream opens: the
//! newest *complete* version at the index the core asked for, complete meaning
//! the checkpoint's own `CURRENT` is there, since the record precedes the
//! checkpoint (D-036) and may name a take still in flight. [`sweep_versions`]
//! deletes the versions that are neither the record's nor pinned by a stream.
//! The as-built behaviour, one mutable directory per index rewritten by each
//! take, is kept as [`Variant::SharedSnapshotDir`] through [`checkpoint_dir`] and
//! [`take`].

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use ananke_env::{Environment, File, FileSystem, OpenOptions};
use ananke_storage::manifest::{self, Manifest, SstMeta};
use ananke_storage::sst::{SstReader, SstWriter};
use ananke_storage::{Value, WriteBatch, ikey};
use bytes::{Bytes, BytesMut};

use crate::core::{Variant, Variants};
use crate::format;
use crate::message::{CHUNK_NUMBERS, Message, SIZE_LIMIT, SnapshotStatus, take_mark};
use crate::store::{self, Damage, KeyPrefix, LostState, RaftStore, SnapshotRecord};
use crate::types::{Configuration, Entry, Index, Payload, ServerId, Term};

/// The staging directory, a well-known path under the server's data directory
/// (RAFT.md §1): where chunks assemble, and what [`adopt_staged`] looks for.
#[must_use]
pub fn staging_dir(engine_dir: &Path) -> PathBuf {
    engine_dir.join("install")
}

/// The directory a checkpoint taken at `index` goes to, under the server's data
/// directory. Never removed once a stream may have read from it; the snapshot
/// record names the one in force. One directory per index, rewritten by every
/// take at that index: the behaviour as built, which
/// [`Variant::SharedSnapshotDir`] keeps; the correct server takes into
/// [`version_dir`] (D-043).
#[must_use]
pub fn checkpoint_dir(engine_dir: &Path, index: Index) -> PathBuf {
    engine_dir.join(format!("snap-{index}"))
}

/// The directory of the `take`th checkpoint this store took, at `index`, under
/// the server's data directory: `snap-<index>-<take>`. Two takes at one index
/// are two directories, and a stream that opened one reads it untouched for its
/// whole life (D-043).
#[must_use]
pub fn version_dir(engine_dir: &Path, index: Index, take: u64) -> PathBuf {
    engine_dir.join(format!("snap-{index}-{take}"))
}

/// The (index, take) a checkpoint directory's name says, if it is one: the
/// versioned `snap-<index>-<take>`, or the shared `snap-<index>` as take 0.
#[must_use]
pub fn parse_version(name: &str) -> Option<(Index, u64)> {
    let rest = name.strip_prefix("snap-")?;
    match rest.split_once('-') {
        Some((index, take)) => Some((index.parse().ok()?, take.parse().ok()?)),
        None => Some((rest.parse().ok()?, 0)),
    }
}

/// Whether the checkpoint in `dir` is complete: its `CURRENT` is there and
/// parses, and its own format record reads as this build's. The engine writes a
/// checkpoint's `CURRENT` last and synced (D-024), the take writes the record
/// after that (PROPOSED D-060), and the snapshot record names the directory
/// before the checkpoint is written (D-036), so the record may name a take still
/// in flight, or one a crash cut short; a stream must open neither, and must
/// never stream a checkpoint without its version.
///
/// # Errors
///
/// The filesystem's, other than a missing file.
pub async fn checkpoint_complete<E: Environment>(env: &E, dir: &Path) -> io::Result<bool> {
    let switched = match read_whole(env, &manifest::current_path(dir)).await? {
        Some(bytes) => manifest::parse_current(&bytes).is_some(),
        None => false,
    };
    // PROPOSED(D-060): every checkpoint carries its own RAFT-FORMAT record, and
    // a checkpoint without one is incomplete: it costs a retake, never a stream
    // of an unversioned store.
    Ok(switched && format::records_this_format(env, dir).await?)
}

/// The newest complete version of the checkpoint at `index` under `engine_dir`,
/// with its take number: what a stream to a follower opens (D-043).
/// None when no complete version of that index exists — the take is in flight,
/// a crash cut it short, or the record is an install's — and the caller should
/// ask for a fresh take.
///
/// # Errors
///
/// The filesystem's, listing the data directory.
pub async fn find_version<E: Environment>(
    env: &E,
    engine_dir: &Path,
    index: Index,
) -> io::Result<Option<(PathBuf, u64)>> {
    let mut takes: Vec<u64> = env
        .fs()
        .read_dir(engine_dir)
        .await?
        .iter()
        .filter_map(|name| parse_version(name.to_str()?))
        .filter(|&(i, _)| i == index)
        .map(|(_, take)| take)
        .collect();
    takes.sort_unstable_by(|a, b| b.cmp(a));
    for take in takes {
        let dir = if take == 0 {
            checkpoint_dir(engine_dir, index)
        } else {
            version_dir(engine_dir, index, take)
        };
        if checkpoint_complete(env, &dir).await? {
            return Ok(Some((dir, take)));
        }
    }
    Ok(None)
}

/// Deletes every version under `engine_dir` that is neither the record's nor
/// pinned, and returns the (index, take) of each (D-043). `pinned`
/// counts the streams reading each directory; a directory with a reader stays.
/// The directories are listed *before* the record is read: a take writes its
/// record before it creates its directory (D-036), so a directory the listing
/// saw and the record does not name is an old version, never one in flight. The
/// filesystem has no directory removal (D-024), so a version is deleted by
/// removing its files, and a directory already empty is not a version.
///
/// # Errors
///
/// The filesystem's or the engine's, reading the record; a file that could not
/// be removed is left for the next sweep.
pub async fn sweep_versions<E: Environment>(
    env: &E,
    store: &RaftStore<E>,
    engine_dir: &Path,
    pinned: &BTreeMap<PathBuf, usize>,
) -> io::Result<Vec<(Index, u64)>> {
    let fs = env.fs();
    let names = fs.read_dir(engine_dir).await?;
    let current = store
        .snapshot_record()
        .await?
        .map(|record| record.dir)
        .unwrap_or_default();
    let mut deleted = Vec::new();
    for name in names {
        let Some(version) = name.to_str().and_then(parse_version) else {
            continue;
        };
        let dir = engine_dir.join(&name);
        if dir.display().to_string() == current || pinned.get(&dir).is_some_and(|&n| n > 0) {
            continue;
        }
        let Ok(files) = fs.read_dir(&dir).await else {
            continue;
        };
        if files.is_empty() {
            continue;
        }
        for file in files {
            let _ = fs.remove_file(&dir.join(file)).await;
        }
        let _ = fs.sync_dir(&dir).await;
        deleted.push(version);
    }
    Ok(deleted)
}

fn bad(what: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, what.to_owned())
}

/// Reads a whole file, or `None` if it does not exist.
async fn read_whole<E: Environment>(env: &E, path: &Path) -> io::Result<Option<Bytes>> {
    let file = match env.fs().open(path, OpenOptions::new().read(true)).await {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    let size = file.size().await?;
    let size = usize::try_from(size).map_err(|_| bad("file too large"))?;
    Ok(Some(file.read_at(0, size).await?))
}

/// Writes a whole file, truncating whatever was there, syncing if asked.
async fn write_file<E: Environment>(
    env: &E,
    path: &Path,
    bytes: &[u8],
    sync: bool,
) -> io::Result<()> {
    let file = env
        .fs()
        .open(
            path,
            OpenOptions::new().write(true).create(true).truncate(true),
        )
        .await?;
    file.write_at(0, Bytes::copy_from_slice(bytes)).await?;
    if sync {
        file.sync().await?;
    }
    Ok(())
}

/// Whether `name` is a file of the store proper: what an adoption deletes from the
/// old store. Checkpoint and staging directories are not.
fn is_store_file(name: &str) -> bool {
    name == "CURRENT"
        || name == "CURRENT.tmp"
        || name.ends_with(".sst")
        || name.ends_with(".wal")
        || name.starts_with("MANIFEST-")
}

/// A file name a chunk may carry: one path component, nothing that walks.
fn valid_name(name: &[u8]) -> bool {
    let Ok(name) = std::str::from_utf8(name) else {
        return false;
    };
    !name.is_empty()
        && name.len() <= 100
        && name != "."
        && name != ".."
        && name != "CURRENT.tmp"
        && !name.contains('/')
        && !name.contains('\\')
}

/// Adopts a completed install at the staging path, if there is one: the switch of
/// RAFT.md §1, run before the engine opens (D-038), in the crash-safe
/// order of D-041. Returns whether a store was adopted. A staging
/// directory with no `CURRENT` at all is an install that never finished and is
/// swept away instead; one whose `CURRENT` exists but does not parse is damage
/// and refused. See the module documentation for the order.
///
/// # Errors
///
/// `InvalidData` carrying a [`LostState`] when the staging directory is damaged
/// — its `CURRENT` or the manifest it names cannot be read, or a table it lists
/// is missing — with nothing touched: the caller should refuse the store the way
/// it refuses one whose recovery lost state. Otherwise the filesystem's, while
/// replacing the old store; the caller should not open the engine after one.
pub async fn adopt_staged<E: Environment>(env: &E, engine_dir: &Path) -> io::Result<bool> {
    adopt_staged_under(env, engine_dir, Variants::correct()).await
}

/// [`adopt_staged`] under `variants`: [`Variant::AdoptionAsBuilt`] runs the
/// adoption as it was built under D-038, which the sweep must catch (RAFT.md §5);
/// every other variant runs the crash-safe order.
///
/// # Errors
///
/// As [`adopt_staged`].
// D-041: the crash-safe adoption and the store identity marker.
// D-045: a variant is a set.
pub async fn adopt_staged_under<E: Environment>(
    env: &E,
    engine_dir: &Path,
    variants: impl Into<Variants>,
) -> io::Result<bool> {
    // D-059: the format is read before anything writes, and an adoption writes.
    // A fresh directory cannot hold a staged install, so there is nothing to
    // adopt; a record that cannot be read is lost state, which the caller
    // decides about, and the adoption of the re-seed that follows rewrites it.
    let rewrite = match format::check_format(env, engine_dir).await? {
        format::Verdict::Fresh(_) => return Ok(false),
        format::Verdict::Recorded { .. } => false,
        format::Verdict::Damaged => true,
    };
    adopt_checked(env, engine_dir, variants.into(), rewrite, true).await
}

/// [`adopt_staged_under`] with the gate already run: `rewrite` says the store's
/// format record could not be read and is to be rewritten once the installed
/// store is in force, and `check_staged` whether the staged install's own record
/// is checked before the first write — off only for the known-buggy start orders
/// a directed test runs beside the correct one (`node::StartOrder`).
///
/// # Errors
///
/// As [`adopt_staged`], plus `InvalidData` carrying a
/// [`FormatRefused`](crate::format::FormatRefused) for a staged install in
/// another format, which is refused with nothing of the store touched.
// PROPOSED(D-060)
pub(crate) async fn adopt_checked<E: Environment>(
    env: &E,
    engine_dir: &Path,
    variants: Variants,
    rewrite: bool,
    check_staged: bool,
) -> io::Result<bool> {
    if variants.contains(Variant::AdoptionAsBuilt) {
        return adopt_staged_as_built(env, engine_dir, rewrite, check_staged).await;
    }
    let fs = env.fs();
    let staging = staging_dir(engine_dir);
    let Ok(names) = fs.read_dir(&staging).await else {
        return Ok(false);
    };
    let Some(current) = read_whole(env, &manifest::current_path(&staging)).await? else {
        // No CURRENT at all: an install that never finished. Sweep it so the
        // next stream starts clean, and the old store stays in force.
        for name in &names {
            let _ = fs.remove_file(&staging.join(name)).await;
        }
        let _ = fs.sync_dir(&staging).await;
        return Ok(false);
    };
    // A CURRENT that exists is a completed install, and one that does not parse
    // is damage: refused, and nothing here is touched.
    let Some(number) = manifest::parse_current(&current) else {
        return Err(LostState::from_damage(Damage::StagingCurrentUnreadable).into_io());
    };
    let staged = match read_whole(env, &manifest::manifest_path(&staging, number)).await? {
        Some(bytes) => Manifest::decode(&bytes)
            .map_err(|_| LostState::from_damage(Damage::StagingManifestUnreadable).into_io())?,
        None => return Err(LostState::from_damage(Damage::StagingManifestUnreadable).into_io()),
    };
    for meta in &staged.ssts {
        if !names
            .iter()
            .any(|n| manifest::sst_of(n) == Some(meta.number))
        {
            return Err(LostState::from_damage(Damage::StagingTableMissing(meta.number)).into_io());
        }
    }
    // D-059: the staged install's own format, read before the first write of
    // this adoption. A stream of another format is refused with nothing of the
    // store touched; one whose record cannot be read is staging damage, refused
    // and never swept (D-041).
    if check_staged {
        format::check_staged_record(env, &staging).await?;
    }
    // The old store's files, listed before anything is copied, and the numbers
    // the copies go under: every staged table one past the highest table on
    // disk and up, the manifest one past the highest manifest, so no copy lands
    // on a file the old store still needs. The staged store's own numbers are
    // the leader's and collide with the receiver's freely. A re-run after a
    // crash lists the earlier copies too and numbers past them; they become
    // orphans the engine's open removes.
    let old = fs.read_dir(engine_dir).await?;
    let sst_base = old
        .iter()
        .filter_map(|n| manifest::sst_of(n))
        .max()
        .unwrap_or(0);
    let manifest_number = old
        .iter()
        .filter_map(|n| manifest::manifest_of(n))
        .max()
        .unwrap_or(0)
        + 1;
    let mut ssts = Vec::with_capacity(staged.ssts.len());
    for meta in &staged.ssts {
        let bytes = read_whole(env, &manifest::sst_path(&staging, meta.number))
            .await?
            .ok_or_else(|| {
                LostState::from_damage(Damage::StagingTableMissing(meta.number)).into_io()
            })?;
        let number = sst_base + meta.number;
        write_file(env, &manifest::sst_path(engine_dir, number), &bytes, true).await?;
        ssts.push(SstMeta {
            number,
            ..meta.clone()
        });
    }
    let adopted = Manifest {
        number: manifest_number,
        next_sst: sst_base + staged.next_sst,
        flushed_seq: staged.flushed_seq,
        ssts,
    };
    write_file(
        env,
        &manifest::manifest_path(engine_dir, adopted.number),
        &adopted.encode(),
        true,
    )
    .await?;
    fs.sync_dir(engine_dir).await?;
    // The switch: CURRENT tmp-and-rename, the commit point of every store switch
    // (D-024). Until this is durable the old CURRENT names the old store, whole.
    write_file(
        env,
        &manifest::current_tmp_path(engine_dir),
        &manifest::encode_current(adopted.number),
        true,
    )
    .await?;
    fs.rename(
        &manifest::current_tmp_path(engine_dir),
        &manifest::current_path(engine_dir),
    )
    .await?;
    fs.sync_dir(engine_dir).await?;
    // PROPOSED(D-060): the store in this directory is the installed one now, so
    // a format record that could not be read is rewritten for it — after the
    // switch, never before, since before it the record would label the old
    // store, whose format could not be read, as this build's. The staging
    // CURRENT is removed last, so a crash anywhere here re-runs the adoption and
    // the rewrite with it.
    if rewrite {
        format::rewrite_format(env, engine_dir).await?;
    }
    // D-044: the store in this directory is the installed one now, so
    // the marker is written fresh and whatever the marker said about the store
    // before it — that it lost state — goes with that store. Straight after the
    // switch, so the window in which a crash leaves the adopted store behind a
    // lost mark, and costs another install, is the smallest it can be; before
    // it, a crash would leave the old store in force with nothing saying it lost
    // state, which is what the mark exists to prevent.
    store::mark_store(env, engine_dir).await?;
    // The old store's files, only now: everything of the store proper that was
    // on disk before the copies, none of which shares a name with a copy. Their
    // log segments go with them; the adopted store starts with an empty log.
    for name in &old {
        let Some(text) = name.to_str() else { continue };
        if text != "CURRENT" && is_store_file(text) {
            let _ = fs.remove_file(&engine_dir.join(name)).await;
        }
    }
    fs.sync_dir(engine_dir).await?;
    // The point of no return: without its CURRENT the staging directory never
    // wins again, so the adopted store's own writes are safe from a replay.
    fs.remove_file(&manifest::current_path(&staging)).await?;
    fs.sync_dir(&staging).await?;
    for name in &names {
        if name.to_str() != Some("CURRENT") {
            let _ = fs.remove_file(&staging.join(name)).await;
        }
    }
    let _ = fs.sync_dir(&staging).await;
    Ok(true)
}

/// The adoption as built under D-038, kept as [`Variant::AdoptionAsBuilt`] for
/// the sweep to catch (RAFT.md §5): the old store's `CURRENT` goes first, then
/// its files, then the staged files are copied with `CURRENT` last, and a
/// staging `CURRENT` that does not parse is swept as debris. Between the old
/// store's removal and the sync of the copies' directory entries the staged
/// store is the only copy; a crash there whose bit rot lands on the staging
/// `CURRENT` leaves nothing, and the next open — with no marker to say the
/// directory was a store — is a fresh one (the nightly's seed 6325).
// D-041: the crash-safe adoption and the store identity marker.
// D-045: a variant is a set.
async fn adopt_staged_as_built<E: Environment>(
    env: &E,
    engine_dir: &Path,
    rewrite: bool,
    check_staged: bool,
) -> io::Result<bool> {
    let fs = env.fs();
    let staging = staging_dir(engine_dir);
    let Ok(names) = fs.read_dir(&staging).await else {
        return Ok(false);
    };
    let current = match read_whole(env, &manifest::current_path(&staging)).await {
        Ok(Some(bytes)) if manifest::parse_current(&bytes).is_some() => bytes,
        _ => {
            // Debris of an install that never finished: sweep it so the next
            // stream starts clean, and the old store stays in force.
            for name in &names {
                let _ = fs.remove_file(&staging.join(name)).await;
            }
            let _ = fs.sync_dir(&staging).await;
            return Ok(false);
        }
    };
    // D-059: the staged install's own format, read before the first write of
    // this adoption, under this variant as under the correct server: the format
    // rule is not what the variant models.
    if check_staged {
        format::check_staged_record(env, &staging).await?;
    }
    // The staged store is complete: it wins. The old store's CURRENT goes first,
    // so a half-adopted old store can never open; the staged CURRENT goes last,
    // so a crash anywhere before it re-runs this adoption on the same bytes.
    let old = fs.read_dir(engine_dir).await?;
    let _ = fs.remove_file(&manifest::current_path(engine_dir)).await;
    fs.sync_dir(engine_dir).await?;
    for name in &old {
        let Some(text) = name.to_str() else { continue };
        if text != "CURRENT" && is_store_file(text) {
            let _ = fs.remove_file(&engine_dir.join(name)).await;
        }
    }
    fs.sync_dir(engine_dir).await?;
    for name in &names {
        let Some(text) = name.to_str() else { continue };
        // PROPOSED(D-060): the staged copy of the format record is not copied
        // over the store's own, which says what the store in this directory is.
        if text == "CURRENT"
            || text == "CURRENT.tmp"
            || text == format::FORMAT_FILE
            || text == format::FORMAT_TMP
        {
            continue;
        }
        let Some(bytes) = read_whole(env, &staging.join(name)).await? else {
            continue;
        };
        write_file(env, &engine_dir.join(name), &bytes, true).await?;
    }
    fs.sync_dir(engine_dir).await?;
    write_file(env, &manifest::current_path(engine_dir), &current, true).await?;
    fs.sync_dir(engine_dir).await?;
    // PROPOSED(D-060): as in the correct adoption, a record that could not be
    // read is rewritten for the store that is in force now.
    if rewrite {
        format::rewrite_format(env, engine_dir).await?;
    }
    // The point of no return: without its CURRENT the staging directory never
    // wins again, so the adopted store's own writes are safe from a replay.
    fs.remove_file(&manifest::current_path(&staging)).await?;
    fs.sync_dir(&staging).await?;
    for name in &names {
        if name.to_str() != Some("CURRENT") {
            let _ = fs.remove_file(&staging.join(name)).await;
        }
    }
    let _ = fs.sync_dir(&staging).await;
    Ok(true)
}

/// Takes a snapshot at `index`, whose entry has `term`: the identity is recorded
/// under `<prefix> / 3 / snapshot` in the live store first, synced, and then the
/// checkpoint is written to `dir`, so the checkpoint's copy of the record precedes
/// the checkpoint's `CURRENT` (RAFT.md §1, D-024). The caller must be the `apply`
/// task with no apply in flight, so `index` is exactly what the checkpoint
/// captures (D-036). Any earlier attempt at `dir` is swept first — a
/// stream reading `dir` is scrambled by that, which is the as-built behaviour
/// [`Variant::SharedSnapshotDir`] keeps; the correct server takes through
/// [`take_version`] (D-043). The record's take counter advances here
/// too, so the numbering of versions is monotone whichever way a take went.
///
/// # Errors
///
/// The engine's or the filesystem's; the record may then name a checkpoint that
/// was never completed, which only ever fails a stream, never the store.
pub async fn take<E: Environment>(
    env: &E,
    store: &RaftStore<E>,
    dir: &Path,
    index: Index,
    term: Term,
    config: &Configuration,
) -> io::Result<()> {
    let number = next_take(store).await?;
    take_numbered(env, store, dir, index, term, config, number).await
}

/// Takes a snapshot at `index` into its own version directory under
/// `engine_dir`, [`version_dir`] numbered by the store's take counter, and
/// returns that directory (D-043). Two takes at one index are two
/// directories, so a stream pinned to the earlier one reads it untouched. The
/// order is [`take`]'s: the record, naming the directory and the new count,
/// synced first; then the checkpoint.
///
/// # Errors
///
/// The engine's or the filesystem's, as for [`take`].
pub async fn take_version<E: Environment>(
    env: &E,
    store: &RaftStore<E>,
    engine_dir: &Path,
    index: Index,
    term: Term,
    config: &Configuration,
) -> io::Result<PathBuf> {
    let number = next_take(store).await?;
    let dir = version_dir(engine_dir, index, number);
    take_numbered(env, store, &dir, index, term, config, number).await?;
    Ok(dir)
}

/// The next take number: one past the record's count, one for a store that
/// never took (D-043).
async fn next_take<E: Environment>(store: &RaftStore<E>) -> io::Result<u64> {
    Ok(store
        .snapshot_record()
        .await?
        .map_or(0, |record| record.take)
        + 1)
}

/// The take itself, numbered: see [`take`].
async fn take_numbered<E: Environment>(
    env: &E,
    store: &RaftStore<E>,
    dir: &Path,
    index: Index,
    term: Term,
    config: &Configuration,
    number: u64,
) -> io::Result<()> {
    let fs = env.fs();
    if let Ok(names) = fs.read_dir(dir).await {
        for name in names {
            let _ = fs.remove_file(&dir.join(name)).await;
        }
        let _ = fs.sync_dir(dir).await;
    }
    store
        .record_snapshot(&SnapshotRecord {
            last_index: index,
            last_term: term,
            config: config.clone(),
            dir: dir.display().to_string(),
            taken: true,
            take: number,
        })
        .await?;
    store.engine().checkpoint(dir).await?;
    // PROPOSED(D-060): the checkpoint's own format record, after the engine's
    // checkpoint, which requires an empty directory. A crash between the two
    // leaves a checkpoint `checkpoint_complete` calls incomplete: a retake, never
    // a stream of a store with no version.
    format::write_checkpoint_record(env, dir).await?;
    Ok(())
}

/// The leader's side of one stream (RAFT.md §1): which follower, which snapshot,
/// which files, and the next byte to send. One chunk is outstanding at a time;
/// the driver resends it on a timeout and moves wherever an acknowledgement says.
pub struct Sender {
    /// The follower being fed.
    pub to: ServerId,
    /// The snapshot's last index.
    pub last_index: Index,
    /// That entry's term.
    pub last_term: Term,
    /// The leader's term when the stream began: part of the stream's identity,
    /// stamped on every chunk.
    pub term: Term,
    /// The mark of the take that is streamed, part of the identity as well; 0 until
    /// [`of_take`](Self::of_take) names one.
    // D-226: a stream is known by its take as well.
    pub take: u32,
    dir: PathBuf,
    /// The checkpoint's files in directory order, each with its size.
    files: Vec<(Bytes, u64)>,
    /// The next byte to send: file position and offset. `file == files.len()`
    /// once everything was sent and the final acknowledgement is awaited.
    file: usize,
    offset: u64,
    /// The number of the chunk outstanding, counted from 1 at the stream's first one; 0 for a
    /// stream whose chunks have none ([`numbered`](Self::numbered)).
    // D-NNN: an answer is known by the chunk that it answers.
    number: u64,
    /// The number of the first chunk since the stream opened or last went back.
    // D-NNN
    pass: u64,
}

impl Sender {
    /// A stream of the checkpoint in `dir` to `to`, under the leader's `term`.
    ///
    /// # Errors
    ///
    /// The filesystem's, or `InvalidData` for an empty checkpoint directory: the
    /// checkpoint recorded was never completed, and the caller should take a
    /// fresh one. `InvalidData` too for a file of [`SIZE_LIMIT`] bytes or more, whose
    /// size no frame can name.
    pub async fn open<E: Environment>(
        env: &E,
        dir: &Path,
        to: ServerId,
        last_index: Index,
        last_term: Term,
        term: Term,
    ) -> io::Result<Self> {
        let fs = env.fs();
        let mut listing = fs.read_dir(dir).await?;
        // PROPOSED(D-060): the record is streamed first, so the receiver writes
        // and syncs it before any staged table exists — and, under
        // `SnapshotWithoutCurrentLast`, before the staged `CURRENT` the variant
        // writes on arrival, which would otherwise reach the adoption as an
        // install with no version. A stable reorder: the final chunk is still
        // the manifest, as it was.
        if let Some(at) = listing
            .iter()
            .position(|n| n.to_str() == Some(format::FORMAT_FILE))
        {
            let record = listing.remove(at);
            listing.insert(0, record);
        }
        let mut files = Vec::new();
        for name in listing {
            let file = fs
                .open(&dir.join(&name), OpenOptions::new().read(true))
                .await?;
            let size = nameable(file.size().await?)?;
            let text = name.to_str().ok_or_else(|| bad("checkpoint file name"))?;
            files.push((Bytes::copy_from_slice(text.as_bytes()), size));
        }
        if files.is_empty() {
            return Err(bad("the checkpoint directory is empty"));
        }
        Ok(Self {
            to,
            last_index,
            last_term,
            term,
            take: 0,
            dir: dir.to_path_buf(),
            files,
            file: 0,
            offset: 0,
            number: 0,
            pass: 0,
        })
    }

    /// The same stream, whose chunks are numbered. A chunk has one number more than the one
    /// before it, and keeps it when it is sent again; an answer names the number of the chunk
    /// that it answers. So [`asks`](Self::asks) can tell a late copy of an answer from what the
    /// follower says now.
    // D-NNN: an answer is known by the chunk that it answers.
    #[must_use]
    pub fn numbered(mut self) -> Self {
        (self.number, self.pass) = (1, 1);
        self
    }

    /// Whether an answer asks something of this stream now. The leader does nothing with one
    /// that does not: a stream sends a chunk for each step that it makes, and none for a copy.
    ///
    /// `More` asks for the next chunk where it takes the stream onward, if it answers a chunk
    /// sent since the stream last went back: what the follower had before that, it may have
    /// lost. It asks the leader to go back where it names an earlier place and answers the
    /// chunk outstanding: that chunk was sent after the follower had said that it was there, so
    /// a follower that gets it and is not there has started over. An earlier place in an answer
    /// to any other chunk is an old one. `Restart` counts for the chunk outstanding alone, so a
    /// copy of it is no second ask. `Installed`, `Waiting` and `Overlaps` name no place.
    ///
    /// An answer that names no number is taken for one to the chunk outstanding: it is from a
    /// follower that does not know the numbers.
    // D-NNN: a stream sends one chunk for each step, not for each copy of an answer.
    #[must_use]
    pub fn asks(&self, status: SnapshotStatus, file: &[u8], offset: u64, answers: u32) -> bool {
        // How many steps ago the chunk that it answers was sent.
        let ago = if answers == 0 {
            0
        } else {
            (u64::from(self.chunk_number()) + CHUNK_NUMBERS - u64::from(answers)) % CHUNK_NUMBERS
        };
        match status {
            SnapshotStatus::Installed | SnapshotStatus::Waiting | SnapshotStatus::Overlaps => true,
            SnapshotStatus::Restart => ago == 0,
            SnapshotStatus::More => match self.place(file, offset) {
                Some(place) if place > (self.file, self.offset) => ago <= self.number - self.pass,
                Some(place) if place < (self.file, self.offset) => ago == 0,
                _ => false,
            },
        }
    }

    /// The number that the chunk outstanding has in its frame, which has 24 bits for it.
    // D-NNN
    fn chunk_number(&self) -> u32 {
        match self.number.checked_sub(1) {
            Some(before) => u32::try_from(before % CHUNK_NUMBERS + 1).expect("24 bits fit 32"),
            None => 0,
        }
    }

    /// The stream takes one step: the next chunk has a number of its own, and is the first of a
    /// pass if the step was `back`.
    // D-NNN
    fn step(&mut self, back: bool) {
        if self.number != 0 {
            self.number += 1;
            if back {
                self.pass = self.number;
            }
        }
    }

    /// The same stream, whose every chunk says that it is of the take numbered `take`: the
    /// receiver then takes no file of another take at this index and term for one of this.
    // D-226: a stream is known by its take as well.
    #[must_use]
    pub fn of_take(mut self, take: u64) -> Self {
        self.take = take_mark(take);
        self
    }

    /// The chunk to send now: at the current position, or the final chunk again
    /// when everything was sent and the answer is still owed.
    ///
    /// # Errors
    ///
    /// The filesystem's, reading the checkpoint's file.
    pub async fn chunk<E: Environment>(&self, env: &E, chunk_bytes: usize) -> io::Result<Message> {
        let (index, offset) = self.position(chunk_bytes);
        let (name, total) = &self.files[index];
        let len = usize::try_from((total - offset).min(chunk_bytes as u64)).expect("chunk fits");
        let data = if len == 0 {
            Bytes::new()
        } else {
            let path = self.dir.join(str::from_utf8(name).expect("listed name"));
            let file = env.fs().open(&path, OpenOptions::new().read(true)).await?;
            let data = file.read_at(offset, len).await?;
            if data.len() != len {
                return Err(bad("checkpoint file shrank"));
            }
            data
        };
        let done = index + 1 == self.files.len() && offset + data.len() as u64 >= *total;
        Ok(Message::InstallSnapshot {
            term: self.term,
            last_index: self.last_index,
            last_term: self.last_term,
            take: self.take,
            file: name.clone(),
            offset,
            total: *total,
            done,
            data,
            number: self.chunk_number(),
        })
    }

    /// The position [`chunk`](Self::chunk) reads: the current one, clamped back to
    /// the final chunk when everything was sent.
    fn position(&self, chunk_bytes: usize) -> (usize, u64) {
        if self.file < self.files.len() {
            return (self.file, self.offset);
        }
        let index = self.files.len() - 1;
        let total = self.files[index].1;
        let last = if total == 0 {
            0
        } else {
            (total - 1) / chunk_bytes as u64 * chunk_bytes as u64
        };
        (index, last)
    }

    /// Whether every byte was sent and only the final answer is owed.
    #[must_use]
    pub fn at_end(&self) -> bool {
        self.file >= self.files.len()
    }

    /// Where the last acknowledgement put the stream, as (file position, offset):
    /// the next byte the receiver wants, `(files, 0)` once everything was
    /// acknowledged, and `(0, 0)` again after a [`restart`](Self::restart). The
    /// `snapshot` task compares it with the furthest point the stream had reached,
    /// which is what re-seed progress means for check quorum (D-049).
    #[must_use]
    pub fn acknowledged(&self) -> (usize, u64) {
        (self.file, self.offset)
    }

    /// The checkpoint directory this stream is pinned to (D-043): the
    /// one it opened, read for its whole life, and what a reader count keeps
    /// from being swept meanwhile.
    #[must_use]
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// The offset of the chunk [`chunk`](Self::chunk) would send: what a
    /// resumption trace reports.
    #[must_use]
    pub fn position_offset(&self, chunk_bytes: usize) -> u64 {
        self.position(chunk_bytes).1
    }

    /// Moves to where an acknowledgement says the receiver is: `file` and
    /// `offset` name the next byte it wants, an empty `file` the very start.
    /// Returns whether the stream moved backwards — a resumption after loss,
    /// worth a trace (RAFT.md §1). An acknowledgement naming no known file is
    /// stale and moves nothing.
    pub fn on_more(&mut self, file: &[u8], offset: u64) -> bool {
        let Some(target) = self.place(file, offset) else {
            return false;
        };
        let rewound = target < (self.file, self.offset);
        if target != (self.file, self.offset) {
            self.step(rewound);
        }
        (self.file, self.offset) = target;
        rewound
    }

    /// The place that an answer names, as (file position, offset): the start of the next file
    /// where it has the whole of one, and `None` for a file that the stream does not have.
    fn place(&self, file: &[u8], offset: u64) -> Option<(usize, u64)> {
        if file.is_empty() {
            return Some((0, 0));
        }
        let index = self.files.iter().position(|(name, _)| name == file)?;
        let size = self.files[index].1;
        Some(if offset >= size {
            (index + 1, 0)
        } else {
            (index, offset)
        })
    }

    /// Starts the stream over from the first byte: the receiver asked.
    pub fn restart(&mut self) {
        self.step(true);
        self.file = 0;
        self.offset = 0;
    }
}

/// What the repair writes into the staged store before its `CURRENT` (RAFT.md §1):
/// the receiver's own identity, which must survive the switch.
pub struct Repair {
    /// The receiver's current term.
    pub term: Term,
    /// The receiver's vote in it.
    pub vote: Option<ServerId>,
    /// The receiver's log entries past the snapshot whose prefix matched: kept.
    pub tail: Vec<Entry>,
    /// Whether the store replaces one that was refused for lost state: the server
    /// then grants no vote, no pre-vote and no lease promise on it, for good.
    // D-035: re-seeded servers are quarantined from voting for good.
    pub quarantined: bool,
    /// Whether a leader has told the receiver's store that its loss is settled. An install
    /// into a live store keeps the word: it changes what the store holds of the log, and the
    /// word speaks of a vote. The caller takes it from the live core together with `term`,
    /// so the staged store never holds it without the term it came in. A re-seed starts
    /// without it. It means nothing where `quarantined` is false.
    // D-212: a re-seeded follower counts behind a fence.
    pub settled: bool,
    /// The incarnation number the staged store carries (RAFT.md §3): the
    /// receiver's own on an install into a live store, and a fresh one on a
    /// re-seed, so a leader that recorded a match index against the lost store
    /// forgets it.
    // D-042: store incarnations.
    pub incarnation: u64,
}

/// The snapshot record a *checkpoint directory* carries for `prefix`, read out of
/// the directory's own tables without opening it as a store.
///
/// The node's live install needs one thing from the bytes it was streamed that no
/// message carries: the configuration in force at the snapshot's last index, which
/// the repair writes into the receiver's snapshot record and which
/// `Raft::restore_compacted` takes as the floor a revert cannot go below (D-029). The
/// receiver cannot use the configuration *it* believes is in force, because a replica
/// being fed a snapshot is behind by definition and a membership change inside the
/// compacted prefix is exactly what it has not seen.
///
/// The one-group install reads it while it verifies the staged store
/// ([`Assembler::on_chunk`]); a live install verifies nothing of its own — the engine
/// does it, at `Engine::open_span_source` — so the read is here, on its own, and reads
/// one key. It is the same walk [`Assembler::finish`] makes over the staged manifest's
/// tables, and it lives in this crate for the reason the layout does: `ananke-raft`
/// owns what a Raft key is, and `ananke-shard` must not learn it (Q40, D-060).
///
/// `Ok(None)` is a whole directory with no record for that prefix, which is a stream
/// of a range whose store never took a snapshot.
///
/// # Errors
///
/// The filesystem's, or `InvalidData` when `CURRENT`, the manifest it names or a table
/// cannot be read — the same damage `Engine::open_span_source` refuses the install for.
// PROPOSED(D-083): the node's live install reads the streamed configuration out of the
// staged directory, because no message carries it.
pub async fn staged_record<E: Environment>(
    env: &E,
    dir: &Path,
    prefix: &KeyPrefix,
) -> io::Result<Option<SnapshotRecord>> {
    match staged_value(env, dir, &prefix.snapshot_key()).await? {
        Some(bytes) => Ok(Some(store::decode_snapshot_record(bytes)?)),
        None => Ok(None),
    }
}

/// The newest live value a *checkpoint directory* holds for `key`, read out of the
/// directory's own tables without opening it as a store: the walk
/// [`staged_record`] makes, for any key.
///
/// The node's install into a placeholder needs one value besides the record: the
/// range's descriptor, which says what span the snapshot is of before anything is
/// installed (SHARD.md §5's overlap rule, Q27). The key is the caller's, built by
/// [`KeyPrefix`]; nothing here reads what the value means (Q40).
///
/// # Errors
///
/// As [`staged_record`]'s.
// D-109: a placeholder's install reads the streamed descriptor before it
// switches.
pub async fn staged_value<E: Environment>(
    env: &E,
    dir: &Path,
    key: &[u8],
) -> io::Result<Option<Bytes>> {
    let fs = env.fs();
    let Some(current) = read_whole(env, &manifest::current_path(dir)).await? else {
        return Err(bad("the staged directory has no CURRENT"));
    };
    let number = manifest::parse_current(&current).ok_or_else(|| bad("the staged CURRENT"))?;
    let staged = match read_whole(env, &manifest::manifest_path(dir, number)).await? {
        Some(bytes) => Manifest::decode(&bytes)?,
        None => return Err(bad("the staged manifest")),
    };
    // The newest write of the key wins, and a table's own `max_seq` orders the tables:
    // the checkpoint's tables are written in key order at one version, so at most one
    // of them holds it, but the walk does not rely on that.
    let mut newest: Option<(u64, Bytes)> = None;
    for meta in &staged.ssts {
        let file = fs
            .open(
                &manifest::sst_path(dir, meta.number),
                OpenOptions::new().read(true),
            )
            .await?;
        let reader = Arc::new(SstReader::open(file).await?);
        let mut entries = reader.iter();
        entries.seek(&ikey::lower_bound(key)).await?;
        while let Some((raw, value)) = entries.next().await? {
            let (user, seq) = ikey::decode(&raw)?;
            if user[..] != key[..] {
                break;
            }
            if newest.as_ref().is_none_or(|(at, _)| seq > *at)
                && let Value::Live(bytes) = value
            {
                newest = Some((seq, bytes));
            }
        }
    }
    Ok(newest.map(|(_, bytes)| bytes))
}

/// The snapshot record a *checkpoint directory* holds for `prefix`, as [`staged_record`]
/// reads it, and with it the value of `next`, a key that sorts after the record's, read
/// **in the record's own walk**: each table's walk goes on from the record's key past
/// any key below `next` and stops at its first entry at or past `next`, which is
/// `next`'s newest version in that table when it is `next`. Across tables the newest
/// wins, as in [`staged_value`]. A run's schedule draws a delay for every read
/// (`FsFaults::latency_min..=latency_max`), so a second walk for `next` would move the
/// schedule of every install. One walk moves none where `next` is the first key after
/// the record's, as the range's descriptor is in a range's state today
/// (`PURPOSE_SNAPSHOT`, then `PURPOSE_DESCRIPTOR`): the entry a walk for the record alone
/// reads to see the record's key end is then `next`'s, or past it. A key added between
/// the two later costs the reads of its entries and does not hide `next`.
///
/// The node's live install reads the range's descriptor this way, to hold the install
/// to the overlap rule before it switches (SHARD.md §5, Q27).
///
/// # Errors
///
/// As [`staged_record`]'s, and `InvalidInput` for a `next` that does not sort after the
/// record's key, which the walk could not see.
// D-110: an install onto an initialised replica reads the streamed span
// for the overlap rule, in the record's own walk.
pub async fn staged_record_and_next<E: Environment>(
    env: &E,
    dir: &Path,
    prefix: &KeyPrefix,
    next: &[u8],
) -> io::Result<(Option<SnapshotRecord>, Option<Bytes>)> {
    let key = prefix.snapshot_key();
    if next <= &key[..] {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "the key read in the record's walk must sort after the record's",
        ));
    }
    let fs = env.fs();
    let Some(current) = read_whole(env, &manifest::current_path(dir)).await? else {
        return Err(bad("the staged directory has no CURRENT"));
    };
    let number = manifest::parse_current(&current).ok_or_else(|| bad("the staged CURRENT"))?;
    let staged = match read_whole(env, &manifest::manifest_path(dir, number)).await? {
        Some(bytes) => Manifest::decode(&bytes)?,
        None => return Err(bad("the staged manifest")),
    };
    let mut newest: Option<(u64, Bytes)> = None;
    let mut following: Option<(u64, Bytes)> = None;
    for meta in &staged.ssts {
        let file = fs
            .open(
                &manifest::sst_path(dir, meta.number),
                OpenOptions::new().read(true),
            )
            .await?;
        let reader = Arc::new(SstReader::open(file).await?);
        let mut entries = reader.iter();
        entries.seek(&ikey::lower_bound(&key)).await?;
        while let Some((raw, value)) = entries.next().await? {
            let (user, seq) = ikey::decode(&raw)?;
            if user[..] != key[..] {
                if user[..] < *next {
                    // A key between the record's and `next`'s: none is written today,
                    // and one added later is walked past rather than taken for the end.
                    continue;
                }
                // The first entry at or past `next` in this table: `next`'s newest
                // version here when it is `next`, and the walk of this table stops
                // either way. Today it is the entry that ends the record's key, where
                // `staged_record`'s walk stops too.
                if user[..] == next[..]
                    && following.as_ref().is_none_or(|(at, _)| seq > *at)
                    && let Value::Live(bytes) = value
                {
                    following = Some((seq, bytes));
                }
                break;
            }
            if newest.as_ref().is_none_or(|(at, _)| seq > *at)
                && let Value::Live(bytes) = value
            {
                newest = Some((seq, bytes));
            }
        }
    }
    let record = match newest {
        Some((_, bytes)) => Some(store::decode_snapshot_record(bytes)?),
        None => None,
    };
    Ok((record, following.map(|(_, bytes)| bytes)))
}

/// The writes an install's repair makes under the **receiver's** key prefix
/// (RAFT.md:225-233), in key order: the receiver's own identity, which must survive
/// the switch.
///
/// This is the one place the list is built. [`Assembler::finish`] writes them into
/// the staged store's own table, before its `CURRENT`, and the node's live install
/// carries the same batch through `Engine::install_spans` (D-066, D-068) — two
/// switches of very different shapes, and one statement of what a repair *is*.
/// Building it twice is how the two would come to disagree.
///
/// `replaced_log` is every log index the installed source holds, so a key the kept
/// tail does not write is tombstoned rather than left as the *leader's* entry at
/// that index. A caller whose source carries no log keys passes an empty set and
/// gets no tombstones, which is not the same thing as forgetting them.
// PROPOSED(D-083): one builder for the repair's writes, shared by the staged
// install and the node's live install.
#[must_use]
pub fn repair_writes(
    prefix: &KeyPrefix,
    repair: &Repair,
    last_index: Index,
    last_term: Term,
    config: &Configuration,
    replaced_log: &BTreeSet<Index>,
) -> WriteBatch {
    let record = SnapshotRecord {
        last_index,
        last_term,
        config: config.clone(),
        dir: String::new(),
        taken: false,
        // The receiver's versions start over on the installed store. A later take
        // may then share a name with a directory the receiver took before — a
        // re-seeded server's lost store may have taken at the very index it takes
        // at again — which is harmless because the next incarnation empties every
        // directory its record does not name before any task of it runs (D-043).
        take: 0,
    };
    let mut writes: BTreeMap<Bytes, Value> = BTreeMap::new();
    writes.insert(
        prefix.hard_key(),
        Value::Live(store::encode_hard(repair.term, repair.vote)),
    );
    writes.insert(
        prefix.applied_key(),
        Value::Live(store::encode_applied(last_index)),
    );
    writes.insert(
        prefix.snapshot_key(),
        Value::Live(store::encode_snapshot_record(&record)),
    );
    // The receiver's `<prefix> / 2 / config` key (RAFT.md §3, D-029): the streamed
    // checkpoint carries the leader's, which may name a configuration entry the kept
    // tail does not hold, and the open refuses a key out of step with the log.
    // Rewritten like the rest of tenant 0: the tail's latest configuration entry
    // when it holds one, and otherwise the snapshot's own configuration at its last
    // index, which the record carries.
    let (config_index, in_force) = repair
        .tail
        .iter()
        .fold(None, |kept, entry| match &entry.payload {
            Payload::Config(config) => Some((entry.index, config.clone())),
            _ => kept,
        })
        .unwrap_or_else(|| (last_index, config.clone()));
    writes.insert(
        prefix.config_key(),
        Value::Live(store::encode_config(config_index, &in_force)),
    );
    // The quarantine key is always written explicitly: set when this store's history
    // was ever re-seeded, and a tombstone otherwise — the streamed checkpoint carries
    // the *leader's* tenant 0, and a flag of the leader's must not quarantine the
    // receiver (D-035).
    if repair.quarantined {
        writes.insert(
            prefix.quarantine_key(),
            Value::Live(store::quarantine_value(repair.settled)),
        );
    } else {
        writes.insert(prefix.quarantine_key(), Value::Tombstone);
    }
    // The incarnation key, for the same reason: the streamed checkpoint carries the
    // leader's number, and the receiver's own must win (D-042).
    writes.insert(
        prefix.incarnation_key(),
        Value::Live(store::encode_incarnation(repair.incarnation)),
    );
    for entry in &repair.tail {
        writes.insert(
            prefix.log_key(entry.index),
            Value::Live(store::encode_entry(entry)),
        );
    }
    for index in replaced_log {
        writes
            .entry(prefix.log_key(*index))
            .or_insert(Value::Tombstone);
    }
    let mut batch = WriteBatch::new();
    for (key, value) in writes {
        match value {
            Value::Live(bytes) => batch.put(key, bytes),
            Value::Tombstone => batch.delete(key),
        };
    }
    batch
}

/// A verified, fully-assembled stream, ready for [`Assembler::finish`].
pub struct Staged {
    /// The sender.
    pub from: ServerId,
    /// The snapshot's last index.
    pub last_index: Index,
    /// That entry's term.
    pub last_term: Term,
    /// The sender's term: the stream's, for the response.
    pub term: Term,
    /// The mark of the stream's take, for the response.
    pub take: u32,
    /// The number of the stream's last chunk, for the response. The caller, which has the
    /// chunk, sets it.
    // D-NNN: an answer is known by the chunk that it answers.
    pub number: u32,
    /// The configuration at the snapshot, from its record.
    pub config: Configuration,
    /// The staged store's manifest, as streamed.
    manifest: Manifest,
}

impl Staged {
    /// What an answer to this stream echoes of it.
    // D-226: a stream is known by its take as well.
    #[must_use]
    pub const fn echoed(&self) -> Echoed {
        (self.last_index, self.last_term, self.take, self.number)
    }
}

/// What feeding one chunk to the [`Assembler`] asks the caller to send back.
pub enum Feed {
    /// Acknowledge with [`SnapshotStatus::More`] naming the next byte wanted.
    Ack {
        /// The file the receiver expects data for.
        file: Bytes,
        /// How many bytes of it the receiver has.
        offset: u64,
    },
    /// Acknowledge with [`SnapshotStatus::Restart`]: the stream cannot continue.
    Restart,
    /// The stream is complete and verified: decide, then call
    /// [`Assembler::finish`] or [`Assembler::abandon`].
    Staged(Staged),
}

/// One in-flight stream at the receiver.
struct Stream {
    from: ServerId,
    last_index: Index,
    last_term: Term,
    term: Term,
    take: u32,
    /// Files fully received, with their sizes.
    done: BTreeMap<Bytes, u64>,
    /// The file arriving now: name, bytes received, total.
    current: Option<(Bytes, u64, u64)>,
    /// The last file completed: where an acknowledgement points between files.
    last_done: Option<(Bytes, u64)>,
    /// The streamed `CURRENT`, held aside in memory so the staging directory is
    /// not a complete store until [`Assembler::finish`] writes its own
    /// (RAFT.md §1); the buggy variant writes it to disk as it arrives.
    current_file: BytesMut,
}

/// The receiver's side of a stream (RAFT.md §1): assembles chunks in the staging
/// directory, acknowledges offsets so a resend resumes rather than restarts, and
/// on the final chunk verifies every staged table with the engine's own checks.
pub struct Assembler<E: Environment> {
    env: E,
    staging: PathBuf,
    variants: Variants,
    /// The group whose Raft state the repair writes: the receiver's own prefix,
    /// not the stream's, which carries the leader's keys under the same one.
    // PROPOSED(D-060): the store parameterised by a key prefix (Q40).
    prefix: KeyPrefix,
    stream: Option<Stream>,
}

impl<E: Environment> Assembler<E> {
    /// An assembler staging under `engine_dir` (see [`staging_dir`]), for the
    /// group `prefix` names.
    // D-045: a variant is a set.
    // PROPOSED(D-060): the store parameterised by a key prefix (Q40).
    pub fn new(
        env: E,
        engine_dir: &Path,
        variants: impl Into<Variants>,
        prefix: KeyPrefix,
    ) -> Self {
        Self {
            env,
            staging: staging_dir(engine_dir),
            variants: variants.into(),
            prefix,
            stream: None,
        }
    }

    /// Feeds one chunk. The identity is (sender, leader term, last index, last
    /// term, take): a chunk of a different identity starts the staging directory over
    /// if it starts a stream (offset 0), and asks for a restart otherwise. The take is
    /// part of it because two takes at one index and term can hold other files, and
    /// other contents under one name: a receiver that took the second's chunks for the
    /// first's would answer with a place that the second does not have, for ever, or
    /// install a store of files that never stood together (D-226). A
    /// duplicate or out-of-order chunk is answered with where the stream stands,
    /// which is what lets the sender resume after loss.
    ///
    /// # Errors
    ///
    /// The filesystem's, or `InvalidData` for a stream that completed but did not
    /// verify; the caller should [`abandon`](Self::abandon) and answer
    /// [`Feed::Restart`].
    #[expect(clippy::too_many_arguments, reason = "a chunk names everything")]
    pub async fn on_chunk(
        &mut self,
        from: ServerId,
        term: Term,
        last_index: Index,
        last_term: Term,
        take: u32,
        file: Bytes,
        offset: u64,
        total: u64,
        done: bool,
        data: Bytes,
    ) -> io::Result<Feed> {
        if !valid_name(&file) {
            return Ok(Feed::Restart);
        }
        let matches = self.stream.as_ref().is_some_and(|s| {
            s.from == from
                && s.term == term
                && s.last_index == last_index
                && s.last_term == last_term
                // D-226: a stream is known by its take as well.
                && s.take == take
        });
        if !matches {
            self.abandon().await;
            if offset != 0 {
                return Ok(Feed::Restart);
            }
            self.env.fs().create_dir_all(&self.staging).await?;
            self.stream = Some(Stream {
                from,
                last_index,
                last_term,
                term,
                take,
                done: BTreeMap::new(),
                current: None,
                last_done: None,
                current_file: BytesMut::new(),
            });
        }
        let stream = self.stream.as_mut().expect("a stream");
        let acceptable = match &stream.current {
            Some((name, have, _)) => *name == file && *have == offset,
            None => offset == 0 && !stream.done.contains_key(&file),
        };
        if !acceptable {
            // A duplicate, or the sender ran ahead: say where the stream stands.
            let (file, offset) = match &stream.current {
                Some((name, have, _)) => (name.clone(), *have),
                None => stream.last_done.clone().unwrap_or((Bytes::new(), 0)),
            };
            return Ok(Feed::Ack { file, offset });
        }
        if stream.current.is_none() {
            stream.current = Some((file.clone(), 0, total));
        }
        let is_current = file[..] == b"CURRENT"[..];
        if is_current {
            stream.current_file.extend_from_slice(&data);
        }
        if !is_current || self.variants.contains(Variant::SnapshotWithoutCurrentLast) {
            // The buggy variant writes the streamed CURRENT straight to disk: the
            // staging directory then looks complete before the repair is durable,
            // and a crash mid-install adopts the leader's state (RAFT.md §5).
            let path = self
                .staging
                .join(std::str::from_utf8(&file).expect("validated name"));
            let handle = self
                .env
                .fs()
                .open(&path, OpenOptions::new().write(true).create(true))
                .await?;
            if !data.is_empty() {
                handle.write_at(offset, data.clone()).await?;
            }
            let complete = offset + data.len() as u64 >= total;
            if complete {
                // The file and its directory entry: a completed file survives a
                // crash, so what an offset was acknowledged for is really there.
                handle.sync().await?;
                self.env.fs().sync_dir(&self.staging).await?;
            }
        }
        let stream = self.stream.as_mut().expect("a stream");
        let received = offset + data.len() as u64;
        if received >= total {
            let (name, _, _) = stream.current.take().expect("the file arriving");
            stream.done.insert(name.clone(), total);
            stream.last_done = Some((name, total));
        } else {
            stream.current = Some((file, received, total));
        }
        if done {
            if stream.current.is_some() {
                // A final chunk that did not complete its file is not a stream.
                return Err(bad("the stream ended mid-file"));
            }
            let staged = self.verify().await?;
            return Ok(Feed::Staged(staged));
        }
        let stream = self.stream.as_ref().expect("a stream");
        let (file, offset) = match &stream.current {
            Some((name, have, _)) => (name.clone(), *have),
            None => stream.last_done.clone().unwrap_or((Bytes::new(), 0)),
        };
        Ok(Feed::Ack { file, offset })
    }

    /// Verifies the completed stream: the streamed `CURRENT` names the manifest,
    /// every table it lists opens and passes the engine's checks, and the staged
    /// snapshot record matches the stream's identity (RAFT.md §1).
    async fn verify(&self) -> io::Result<Staged> {
        // D-059: the stream's own format, before the manifest and before any
        // table is opened: a checkpoint of another format, or one carrying no
        // record at all, is refused unread and none of its keys is looked at.
        format::check_staged_record(&self.env, &self.staging).await?;
        let stream = self.stream.as_ref().expect("a stream");
        let number =
            manifest::parse_current(&stream.current_file).ok_or_else(|| bad("streamed CURRENT"))?;
        let bytes = read_whole(&self.env, &manifest::manifest_path(&self.staging, number))
            .await?
            .ok_or_else(|| bad("the streamed manifest is missing"))?;
        let staged = Manifest::decode(&bytes)?;
        let mut best: Option<(u64, Value)> = None;
        for meta in &staged.ssts {
            let file = self
                .env
                .fs()
                .open(
                    &manifest::sst_path(&self.staging, meta.number),
                    OpenOptions::new().read(true),
                )
                .await?;
            let reader = SstReader::open(file).await?;
            reader.verify().await?;
            if let Some((seq, value)) = reader.get(&self.prefix.snapshot_key(), u64::MAX).await?
                && best.as_ref().is_none_or(|(s, _)| seq > *s)
            {
                best = Some((seq, value));
            }
        }
        let Some((_, Value::Live(bytes))) = best else {
            return Err(bad("the staged store has no snapshot record"));
        };
        let record = store::decode_snapshot_record(bytes)?;
        if record.last_index != stream.last_index || record.last_term != stream.last_term {
            return Err(bad("the staged record does not match the stream"));
        }
        Ok(Staged {
            from: stream.from,
            last_index: stream.last_index,
            last_term: stream.last_term,
            term: stream.term,
            take: stream.take,
            number: 0,
            config: record.config,
            manifest: staged,
        })
    }

    /// Completes the install (RAFT.md §1): one repair table and a new manifest
    /// carry the receiver's identity — `repair`'s hard state, the applied index
    /// at the snapshot, the snapshot record, the kept log tail, tombstones for
    /// the leader's log keys, and the quarantine flag for a re-seed — and only
    /// then is the staged `CURRENT` written, tmp-and-rename, the way every store
    /// switch commits (D-024). After this the staged store is a complete install
    /// for [`adopt_staged`].
    ///
    /// # Errors
    ///
    /// The filesystem's; the caller should [`abandon`](Self::abandon) and answer
    /// [`Feed::Restart`].
    pub async fn finish(&mut self, staged: &Staged, repair: &Repair) -> io::Result<()> {
        let fs = self.env.fs();
        let seq = staged.manifest.flushed_seq + 1;
        // Every log key the staged tables hold: the leader's log, to be replaced
        // by the kept tail.
        let log_span = self.prefix.purpose_span(store::PURPOSE_LOG);
        let (start, end) = (log_span.start, log_span.end);
        let mut held: BTreeSet<Index> = BTreeSet::new();
        for meta in &staged.manifest.ssts {
            let file = fs
                .open(
                    &manifest::sst_path(&self.staging, meta.number),
                    OpenOptions::new().read(true),
                )
                .await?;
            let reader = Arc::new(SstReader::open(file).await?);
            let mut entries = reader.iter();
            entries.seek(&ikey::lower_bound(&start)).await?;
            while let Some((key, _)) = entries.next().await? {
                let (user, _) = ikey::decode(&key)?;
                if user[..] >= end[..] {
                    break;
                }
                if let Some(index) = self.prefix.log_index(&user) {
                    held.insert(index);
                }
            }
        }
        // The repair's writes, from the one builder both installs use
        // ([`repair_writes`]). The staged tables hold the *leader's* log keys, so
        // `held` is what the kept tail must tombstone back out; the node's live
        // install streams no log keys at all and passes an empty set there.
        let writes = repair_writes(
            &self.prefix,
            repair,
            staged.last_index,
            staged.last_term,
            &staged.config,
            &held,
        );
        let mut writer = SstWriter::new();
        // `repair_writes` emits its ops in key order, which is the order
        // `SstWriter::add` requires and the order this loop had when it walked a
        // `BTreeMap`.
        for (key, value) in writes.ops() {
            writer.add(key, seq, value);
        }
        let (first_key, last_key) = writer.key_range().expect("repair writes");
        let (first_seq, max_seq) = writer.seq_range().expect("repair writes");
        let entries = writer.entries();
        let bytes = writer.finish();
        let number = staged.manifest.next_sst;
        let meta = SstMeta {
            number,
            level: 0,
            first_seq,
            max_seq,
            entries,
            bytes: bytes.len() as u64,
            first_key,
            last_key,
        };
        write_file(
            &self.env,
            &manifest::sst_path(&self.staging, number),
            &bytes,
            true,
        )
        .await?;
        let mut ssts = staged.manifest.ssts.clone();
        ssts.push(meta);
        let repaired = Manifest {
            number: staged.manifest.number + 1,
            next_sst: number + 1,
            flushed_seq: seq,
            ssts,
        };
        write_file(
            &self.env,
            &manifest::manifest_path(&self.staging, repaired.number),
            &repaired.encode(),
            true,
        )
        .await?;
        // CURRENT last: the write that makes the install exist (D-024).
        write_file(
            &self.env,
            &manifest::current_tmp_path(&self.staging),
            &manifest::encode_current(repaired.number),
            true,
        )
        .await?;
        fs.rename(
            &manifest::current_tmp_path(&self.staging),
            &manifest::current_path(&self.staging),
        )
        .await?;
        fs.sync_dir(&self.staging).await?;
        self.stream = None;
        Ok(())
    }

    /// Drops the stream and sweeps the staging directory's files: a failed
    /// verify, an identity change, or an install the server decided against. A
    /// `CURRENT` there is left where it is: it is a completed install, one the
    /// server acknowledged and its next start adopts, or a damaged one its next
    /// start refuses — and either way only the next completed install's own
    /// `CURRENT` replaces it, so no start in between finds an unfinished install
    /// and falls back to the old store, which the acknowledged install
    /// superseded (D-041).
    pub async fn abandon(&mut self) {
        self.stream = None;
        let fs = self.env.fs();
        if let Ok(names) = fs.read_dir(&self.staging).await {
            for name in names {
                // D-041: the acknowledged install's commit point stays.
                if name.to_str() == Some("CURRENT") {
                    continue;
                }
                let _ = fs.remove_file(&self.staging.join(name)).await;
            }
            let _ = fs.sync_dir(&self.staging).await;
        }
    }
}

/// The size of a checkpoint's file, where a frame can name it. A longer file is refused as
/// the stream opens, and never sent under a size that was cut.
// D-226: the bits above a size carry the take's mark.
fn nameable(size: u64) -> io::Result<u64> {
    if size < SIZE_LIMIT {
        Ok(size)
    } else {
        Err(bad("a checkpoint file of 2^40 bytes or more"))
    }
}

/// What an answer echoes of the chunk that it answers: the snapshot's last index, that
/// entry's term, the mark of the take, and the chunk's number. The sender knows by the first
/// three which of its streams the answer is to (D-226), and by the last which chunk of it.
// D-NNN: an answer is known by the chunk that it answers.
pub type Echoed = (Index, Term, u32, u32);

/// The receiver's acknowledgement of a chunk, ready to send.
#[must_use]
pub fn ack(term: Term, staged: Echoed, file: Bytes, offset: u64) -> Message {
    Message::InstallSnapshotResponse {
        term,
        last_index: staged.0,
        last_term: staged.1,
        take: staged.2,
        file,
        offset,
        status: SnapshotStatus::More,
        incarnation: 0,
        answers: staged.3,
    }
}

/// The receiver's answer that the install is complete, or was already held.
#[must_use]
pub fn installed(term: Term, staged: Echoed) -> Message {
    Message::InstallSnapshotResponse {
        term,
        last_index: staged.0,
        last_term: staged.1,
        take: staged.2,
        file: Bytes::new(),
        offset: 0,
        status: SnapshotStatus::Installed,
        incarnation: 0,
        answers: 0,
    }
}

/// The receiver's answer that the stream must start over.
#[must_use]
pub fn start_over(term: Term, staged: Echoed) -> Message {
    Message::InstallSnapshotResponse {
        term,
        last_index: staged.0,
        last_term: staged.1,
        take: staged.2,
        file: Bytes::new(),
        offset: 0,
        status: SnapshotStatus::Restart,
        incarnation: 0,
        answers: staged.3,
    }
}

/// The receiver's answer that the stream must wait for a slot under its receive cap:
/// nothing was staged, nothing was disturbed, and this stream has covered no ground it
/// has to cover again (RAFT.md:214-218).
///
/// The one-group receiver has no cap and never sends this; a node does (D-075), and
/// the answer is separate from [`start_over`] so that RAFT.md:210-212's restart bound
/// counts a start-over and not a stream waiting its turn (D-090).
// PROPOSED(D-090): a cap-wait is answered as a wait, not as a start-over.
#[must_use]
pub fn waiting(term: Term, staged: Echoed) -> Message {
    Message::InstallSnapshotResponse {
        term,
        last_index: staged.0,
        last_term: staged.1,
        take: staged.2,
        file: Bytes::new(),
        offset: 0,
        status: SnapshotStatus::Waiting,
        incarnation: 0,
        answers: staged.3,
    }
}

/// The receiver's answer that the stream completed and its snapshot was not installed,
/// because its span overlaps another initialised replica on the receiving node (the
/// range layer's overlap rule, SHARD.md §5, Q27), or because the node has left the range
/// since the checkpoint (SHARD.md §7). Nothing is wrong with the checkpoint,
/// so this is not a [`start_over`] and RAFT.md:210-212's restart bound does not count
/// it (#177). Only a node's receiver sends it; the one-group server holds one group and
/// never does.
// D-110: the overlap rule's refusal is its own status.
// D-211: the same answer to a node that comes back.
#[must_use]
pub fn overlaps(term: Term, staged: Echoed) -> Message {
    Message::InstallSnapshotResponse {
        term,
        last_index: staged.0,
        last_term: staged.1,
        take: staged.2,
        file: Bytes::new(),
        offset: 0,
        status: SnapshotStatus::Overlaps,
        incarnation: 0,
        answers: staged.3,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::time::Duration;

    use ananke_env::sim::{Sim, SimConfig};

    use super::*;
    use crate::store::{PURPOSE_DESCRIPTOR, PURPOSE_SNAPSHOT};

    /// A table's entries, in key order: (user key, sequence number, value).
    type Table = Vec<(Bytes, u64, Value)>;

    /// A file is refused from 2^40 bytes on, and one byte less is named whole.
    // D-226: the bits above a size carry the take's mark.
    #[test]
    fn a_file_that_no_frame_can_name_is_refused() {
        assert_eq!(nameable(SIZE_LIMIT - 1).expect("it fits"), SIZE_LIMIT - 1);
        for size in [SIZE_LIMIT, SIZE_LIMIT + 1, u64::MAX] {
            let refused = nameable(size).expect_err("it does not fit");
            assert_eq!(refused.kind(), io::ErrorKind::InvalidData);
        }
    }

    /// Every answer to a chunk echoes the identity of the chunk's stream.
    // D-226: a stream is known by its take as well.
    #[test]
    fn every_answer_echoes_its_streams_identity() {
        let at: Echoed = (30, 2, 7, 5);
        let place = (Bytes::from_static(b"000001.sst"), 512);
        for (answer, says) in [
            (ack(4, at, place.0, place.1), SnapshotStatus::More),
            (installed(4, at), SnapshotStatus::Installed),
            (start_over(4, at), SnapshotStatus::Restart),
            (waiting(4, at), SnapshotStatus::Waiting),
            (overlaps(4, at), SnapshotStatus::Overlaps),
        ] {
            let Message::InstallSnapshotResponse {
                term,
                last_index,
                last_term,
                take,
                status,
                answers,
                ..
            } = answer
            else {
                unreachable!("an answer to a chunk")
            };
            assert_eq!((term, status), (4, says));
            // D-NNN: and the number of its chunk, but for `Installed`, which is true whichever
            // chunk it came to.
            let number = if says == SnapshotStatus::Installed {
                0
            } else {
                5
            };
            assert_eq!(
                (last_index, last_term, take, answers),
                (at.0, at.1, at.2, number),
                "{says:?}"
            );
        }
    }

    /// Writes `tables` into `dir` as a checkpoint directory: each a table of its own,
    /// numbered from 1, one manifest listing them oldest first, and `CURRENT` last.
    async fn write_checkpoint<E: Environment>(env: &E, dir: &Path, tables: &[Table]) {
        env.fs().create_dir_all(dir).await.expect("the directory");
        let mut ssts = Vec::new();
        for (at, table) in tables.iter().enumerate() {
            let number = at as u64 + 1;
            let mut writer = SstWriter::new();
            for (key, seq, value) in table {
                writer.add(key, *seq, value);
            }
            let (first_key, last_key) = writer.key_range().expect("a table of entries");
            let (first_seq, max_seq) = writer.seq_range().expect("a table of entries");
            let entries = writer.entries();
            let bytes = writer.finish();
            write_file(env, &manifest::sst_path(dir, number), &bytes, true)
                .await
                .expect("the table");
            ssts.push(SstMeta {
                number,
                level: 0,
                first_seq,
                max_seq,
                entries,
                bytes: bytes.len() as u64,
                first_key,
                last_key,
            });
        }
        let staged = Manifest {
            number: 1,
            next_sst: tables.len() as u64 + 1,
            flushed_seq: 100,
            ssts,
        };
        write_file(
            env,
            &manifest::manifest_path(dir, 1),
            &staged.encode(),
            true,
        )
        .await
        .expect("the manifest");
        write_file(
            env,
            &manifest::current_path(dir),
            &manifest::encode_current(1),
            true,
        )
        .await
        .expect("CURRENT");
    }

    /// Runs `body` on one simulated node and returns what it returned.
    fn on_a_node<T, F>(body: impl FnOnce(ananke_env::sim::SimEnv) -> F + Send + 'static) -> T
    where
        T: Send + 'static,
        F: std::future::Future<Output = T> + Send + 'static,
    {
        let mut sim = Sim::new(SimConfig::new(3));
        let node = sim.add_node();
        let env = sim.env(node);
        let out: Arc<Mutex<Option<T>>> = Arc::default();
        env.clone().spawn("test", {
            let out = out.clone();
            async move {
                let value = body(env).await;
                *out.lock().expect("the result") = Some(value);
            }
        });
        sim.run_for(Duration::from_secs(5));
        let value = out.lock().expect("the result").take();
        value.expect("the body finished")
    }

    /// The record and descriptor a walk finds in a checkpoint of `tables`, decoded: the
    /// record's last index, and the descriptor's bytes.
    fn walked(tables: Vec<Table>) -> io::Result<(Option<Index>, Option<Bytes>)> {
        on_a_node(move |env| async move {
            let dir = PathBuf::from("/staged");
            write_checkpoint(&env, &dir, &tables).await;
            let prefix = KeyPrefix::group(2);
            staged_record_and_next(&env, &dir, &prefix, &prefix.descriptor_key())
                .await
                .map(|(record, next)| (record.map(|record| record.last_index), next))
        })
    }

    fn record(at: Index) -> Value {
        Value::Live(store::encode_snapshot_record(&SnapshotRecord {
            last_index: at,
            last_term: 2,
            config: Configuration::of(&[ServerId(1), ServerId(2), ServerId(3)]),
            dir: String::new(),
            taken: true,
            take: 1,
        }))
    }

    fn live(bytes: &'static [u8]) -> Value {
        Value::Live(Bytes::from_static(bytes))
    }

    /// The record's walk finds the descriptor wherever the checkpoint's tables put it,
    /// and nothing where there is none (#180's review, B2): the overlap rule on an
    /// install onto an initialised replica reads it here, and fails closed on a miss, so
    /// a walk that never finds it now refuses every install rather than switching the
    /// rule off. Six layouts: the descriptor in the record's table; in a later table
    /// beside a key after it; alone in a table; absent; behind a key between the two,
    /// which the walk skips; and in two tables, where the newer wins.
    // D-110: the record's walk reads the descriptor, wherever it is.
    #[test]
    fn the_records_walk_finds_the_descriptor_in_any_table_and_nothing_where_there_is_none() {
        let prefix = KeyPrefix::group(2);
        let (snapshot, descriptor) = (prefix.snapshot_key(), prefix.descriptor_key());
        let hard = prefix.key(crate::store::PURPOSE_META, b"hard");
        let after = prefix.key(PURPOSE_DESCRIPTOR + 1, b"after");
        let between = prefix.key(PURPOSE_SNAPSHOT, b"zz-between");
        assert!(snapshot < between && between < descriptor && descriptor < after);
        let found = |tables: Vec<Table>| walked(tables).expect("the walk reads");
        // In the record's own table, the entry after the record's.
        assert_eq!(
            found(vec![vec![
                (hard.clone(), 9, live(b"hard")),
                (snapshot.clone(), 9, record(40)),
                (descriptor.clone(), 9, live(b"d")),
                (after.clone(), 9, live(b"a")),
            ]]),
            (Some(40), Some(Bytes::from_static(b"d")))
        );
        // In a later table, beside a key after it.
        assert_eq!(
            found(vec![
                vec![
                    (hard.clone(), 9, live(b"hard")),
                    (snapshot.clone(), 9, record(40))
                ],
                vec![
                    (descriptor.clone(), 9, live(b"d")),
                    (after.clone(), 9, live(b"a"))
                ],
            ]),
            (Some(40), Some(Bytes::from_static(b"d")))
        );
        // Alone in a table.
        assert_eq!(
            found(vec![
                vec![(snapshot.clone(), 9, record(40))],
                vec![(descriptor.clone(), 9, live(b"d"))],
            ]),
            (Some(40), Some(Bytes::from_static(b"d")))
        );
        // Absent: the record and nothing else.
        assert_eq!(
            found(vec![vec![
                (snapshot.clone(), 9, record(40)),
                (after.clone(), 9, live(b"a")),
            ]]),
            (Some(40), None)
        );
        // Behind a key between the record's and the descriptor's.
        assert_eq!(
            found(vec![vec![
                (snapshot.clone(), 9, record(40)),
                (between.clone(), 9, live(b"b")),
                (descriptor.clone(), 9, live(b"d")),
            ]]),
            (Some(40), Some(Bytes::from_static(b"d")))
        );
        // In two tables: the newer write wins, whichever table holds it.
        assert_eq!(
            found(vec![
                vec![
                    (snapshot.clone(), 9, record(40)),
                    (descriptor.clone(), 12, live(b"new"))
                ],
                vec![(descriptor.clone(), 7, live(b"old"))],
            ]),
            (Some(40), Some(Bytes::from_static(b"new")))
        );
        // And the record alone is what `staged_record` reads.
        let record_only = on_a_node(move |env| async move {
            let dir = PathBuf::from("/staged");
            write_checkpoint(
                &env,
                &dir,
                &[vec![
                    (snapshot.clone(), 9, record(40)),
                    (descriptor.clone(), 9, live(b"d")),
                ]],
            )
            .await;
            staged_record(&env, &dir, &KeyPrefix::group(2))
                .await
                .map(|record| record.map(|record| record.last_index))
        });
        assert_eq!(record_only.expect("the walk reads"), Some(40));
    }

    /// A key that does not sort after the record's is refused, since the walk starts at
    /// the record's key and could never see it.
    // D-110
    #[test]
    fn the_records_walk_refuses_a_key_it_could_not_see() {
        let refused = on_a_node(|env| async move {
            let dir = PathBuf::from("/staged");
            let prefix = KeyPrefix::group(2);
            write_checkpoint(&env, &dir, &[vec![(prefix.snapshot_key(), 9, record(40))]]).await;
            staged_record_and_next(&env, &dir, &prefix, &prefix.hard_key())
                .await
                .map(|_| ())
                .map_err(|error| error.kind())
        });
        assert_eq!(refused, Err(io::ErrorKind::InvalidInput));
    }

    /// A stream of three files, `a` of 2,500 bytes, `b` of none and `c` of 1,000, whose first
    /// chunk is outstanding.
    // D-NNN: a stream sends one chunk for each step, not for each copy of an answer.
    fn a_numbered_stream() -> Sender {
        let file = |name: &'static str, size| (Bytes::from_static(name.as_bytes()), size);
        let sender = Sender {
            to: ServerId(2),
            last_index: 40,
            last_term: 3,
            term: 4,
            take: 7,
            dir: PathBuf::new(),
            files: vec![file("a", 2500), file("b", 0), file("c", 1000)],
            file: 0,
            offset: 0,
            number: 0,
            pass: 0,
        };
        sender.numbered()
    }

    /// Whether `More` of `file` at `offset`, in answer to the chunk `answers`, asks something of
    /// the stream. The stream does it if so, as both servers' tasks do.
    fn hears(sender: &mut Sender, file: &str, offset: u64, answers: u32) -> bool {
        let asks = sender.asks(SnapshotStatus::More, file.as_bytes(), offset, answers);
        if asks {
            sender.on_more(file.as_bytes(), offset);
        }
        asks
    }

    /// A stream goes on once for each step of the follower. A copy of an answer names the place
    /// where the stream stands or an earlier one, and asks for nothing, however late it comes.
    // D-NNN
    #[test]
    fn a_copy_of_an_answer_asks_for_no_chunk() {
        let mut sender = a_numbered_stream();
        assert!(hears(&mut sender, "a", 1000, 1));
        assert_eq!(sender.chunk_number(), 2);
        assert!(
            !hears(&mut sender, "a", 1000, 1),
            "a copy of the first answer"
        );
        assert!(hears(&mut sender, "a", 2000, 2));
        for (offset, answers) in [(1000, 1), (2000, 2), (1000, 2)] {
            assert!(!hears(&mut sender, "a", offset, answers), "{offset}");
        }
        assert_eq!(sender.acknowledged(), (0, 2000));
        // The answer to the chunk outstanding was lost, and one to a copy of the first chunk
        // says where the follower stands now. It takes the stream onward.
        assert!(hears(&mut sender, "a", 2500, 1));
        assert_eq!((sender.acknowledged(), sender.chunk_number()), ((1, 0), 4));
        // `b` holds nothing, so an answer that names it has the whole of it.
        assert!(hears(&mut sender, "b", 0, 4));
        assert!(hears(&mut sender, "c", 1000, 5));
        assert!(sender.at_end());
        assert!(!hears(&mut sender, "c", 1000, 5), "a copy at the end");
        assert!(
            !hears(&mut sender, "d", 10, 6),
            "a file that the stream does not have"
        );
    }

    /// A follower that has started over names an earlier place in its answer to the chunk
    /// outstanding, and the stream goes back there once. An older answer that names the same
    /// place moves nothing, before the step back or after the follower has gone on. Nor does one
    /// from before the step back that names a later place: the follower has lost what it tells of.
    // D-NNN
    #[test]
    fn a_stream_goes_back_for_the_chunk_outstanding_alone() {
        let mut sender = a_numbered_stream();
        assert!(hears(&mut sender, "a", 1000, 1));
        assert!(hears(&mut sender, "a", 2000, 2));
        assert!(!hears(&mut sender, "a", 1000, 1), "an old answer");
        assert!(
            hears(&mut sender, "a", 1000, 3),
            "the follower stands there"
        );
        assert_eq!(
            (sender.acknowledged(), sender.chunk_number()),
            ((0, 1000), 4)
        );
        assert!(!hears(&mut sender, "a", 1000, 3), "its copy");
        assert!(
            !hears(&mut sender, "a", 2500, 3),
            "from before the step back"
        );
        assert!(hears(&mut sender, "a", 2000, 4), "the follower goes on");
        assert!(
            !hears(&mut sender, "a", 1000, 3),
            "the copy comes after that"
        );
        assert!(
            !hears(&mut sender, "a", 2500, 3),
            "still from before the step back"
        );
        assert_eq!(
            (sender.acknowledged(), sender.chunk_number()),
            ((0, 2000), 5)
        );
        assert!(hears(&mut sender, "a", 2500, 5));
    }

    /// An ask to start over counts for the chunk outstanding alone. So a copy of it neither
    /// sends the first chunk again nor spends the bound on restarts.
    // D-NNN
    #[test]
    fn a_copy_of_an_ask_to_start_over_is_no_second_ask() {
        let mut sender = a_numbered_stream();
        assert!(hears(&mut sender, "a", 1000, 1));
        let again =
            |sender: &Sender, answers| sender.asks(SnapshotStatus::Restart, b"", 0, answers);
        assert!(!again(&sender, 1), "to a chunk before the one outstanding");
        assert!(again(&sender, 2));
        sender.restart();
        assert_eq!((sender.acknowledged(), sender.chunk_number()), ((0, 0), 3));
        assert!(!again(&sender, 2), "a copy");
        assert!(
            !hears(&mut sender, "a", 1000, 1),
            "a place from before the restart"
        );
        assert!(again(&sender, 3), "the follower asks once more");
        for status in [
            SnapshotStatus::Installed,
            SnapshotStatus::Waiting,
            SnapshotStatus::Overlaps,
        ] {
            assert!(
                sender.asks(status, b"", 0, 1),
                "{} names no place",
                status.name()
            );
        }
        // A follower that names no chunk is taken at its word.
        assert!(again(&sender, 0));
        assert!(sender.asks(SnapshotStatus::More, b"a", 1000, 0));
        assert!(
            !sender.asks(SnapshotStatus::More, b"", 0, 0),
            "where the stream stands"
        );
    }

    /// The number behind the largest one that a frame can carry is 1, and an answer to the
    /// chunk before it is still known for an old one.
    // D-NNN
    #[test]
    fn the_numbers_of_a_streams_chunks_go_round() {
        let mut sender = a_numbered_stream();
        (sender.number, sender.pass) = (CHUNK_NUMBERS, CHUNK_NUMBERS - 5);
        let last = sender.chunk_number();
        assert_eq!(last, 0xff_ffff);
        assert!(hears(&mut sender, "a", 1000, last));
        assert_eq!(sender.chunk_number(), 1);
        assert!(
            !hears(&mut sender, "", 0, last),
            "an earlier place in an old answer"
        );
        assert!(hears(&mut sender, "a", 2000, last), "a later one");
        assert!(
            !hears(&mut sender, "a", 2500, last - 6),
            "from before the pass"
        );
        assert!(hears(&mut sender, "a", 1000, 2), "the chunk outstanding");
    }

    /// The stream of the variant numbers nothing, so its chunks are the ones of before.
    // D-NNN
    #[test]
    fn a_stream_that_is_not_numbered_stays_so() {
        let mut sender = a_numbered_stream();
        (sender.number, sender.pass) = (0, 0);
        sender.on_more(b"a", 1000);
        sender.restart();
        assert_eq!(sender.chunk_number(), 0);
    }
}
