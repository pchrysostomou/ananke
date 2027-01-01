//! What [`State::step`] asks for, done on a disk.
// D-306

use std::io;
use std::path::Path;
use std::time::Duration;

use ananke_env::{Clock, Environment, File, FileSystem, OpenOptions, TraceEvent, error_while};
use ananke_raft::format::{NUMBERED_FORMAT, Verdict, check_format, record_numbered_format};
use ananke_raft::store::{Marker, before_the_engine, mark_store, mark_store_joining, marker_bytes};
use ananke_storage::{Engine, EngineConfig, WriteBatch};
use bytes::Bytes;

use super::file::{self, FILE, FILE_NEW, Read};
use super::step::{
    Action, End, EngineDir, EngineSays, Event, Failure, Found, NodeSays, Own, State,
};
use super::{NodeFile, Standing, Told, Variant, Wire};
use crate::collection::inventory_dir;
use crate::reseed::{FIRST_GENERATION, generation_dir, generation_of};

/// How often a node that waits looks at its disk.
pub(super) const LOOK: Duration = Duration::from_secs(60);

/// How a node's start has ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Began {
    /// A server is to run on this store ([`Action::Run`]).
    Runs(Option<u64>),
    /// The process ends.
    Ends(End),
}

/// What hears each event of a start beside the trace ([`Disk::telling`]).
type Tells = Box<dyn Fn(&TraceEvent) + Send + Sync>;

/// The disk of a node: `NODE`, and the engine beside it.
pub struct Disk<E: Environment> {
    env: E,
    engine: EngineConfig,
    first: Option<WriteBatch>,
    variant: Variant,
    tells: Option<Tells>,
}

/// What comes behind the actions of a step.
enum Next {
    Event(Event),
    Waits,
    Began(Began),
}

impl<E: Environment> Disk<E> {
    /// The disk whose engine `engine` names; `NODE` stands beside that directory. An engine that a
    /// joining node makes begins with `first`: the first state of a cluster, or nothing.
    pub fn new(env: E, engine: EngineConfig, first: Option<WriteBatch>, variant: Variant) -> Self {
        Self {
            env,
            engine,
            first,
            variant,
            tells: None,
        }
    }

    /// Gives `tells` each event of the start as well, so that a program can say it in words for a person.
    // D-310
    #[must_use]
    pub fn telling(mut self, tells: impl Fn(&TraceEvent) + Send + Sync + 'static) -> Self {
        self.tells = Some(Box::new(tells));
        self
    }

    /// A start, up to where a server runs or the process ends. A node that waits stays here, and
    /// without a socket it hears nobody.
    pub async fn begin(&self, state: &mut State) -> Began {
        self.drive(state, None).await
    }

    /// [`Disk::begin`] of a node that hears the others and its operator at `wire` while it waits.
    // D-309
    pub async fn begin_at(&self, state: &mut State, wire: &mut Wire<'_, E>) -> Began {
        let began = self.drive(state, Some(wire)).await;
        // Who gave the order hears the end of it.
        if let (Began::Runs(Some(_)), Some(node)) = (&began, state.node()) {
            wire.tell(Told::Member(node.node, node.cluster)).await;
        }
        began
    }

    async fn drive(&self, state: &mut State, mut wire: Option<&mut Wire<'_, E>>) -> Began {
        let mut event = Event::Start;
        loop {
            let actions = state.step(event);
            // What the step has read counts for its own writes. What it writes counts once it is done.
            let last = state.node().cloned();
            // A start on the disk of another node or `[cluster]` writes nothing, and says who it is all
            // the same.
            if let (Some(wire), Some(node)) = (wire.as_deref_mut(), state.stands()) {
                wire.becomes(&node);
            }
            // D-321
            if let Some(wire) = wire.as_deref_mut() {
                wire.replaces = state.replaces();
            }
            event = match self.perform(last, actions, wire.as_deref_mut()).await {
                Next::Event(event) => event,
                Next::Waits => match wire.as_deref_mut() {
                    Some(wire) => wire.next().await,
                    None => {
                        self.env.clock().sleep(LOOK).await;
                        Event::Minute
                    }
                },
                Next::Began(began) => {
                    state.step(Event::Done);
                    return began;
                }
            };
        }
    }

    /// Does `actions` in their order, up to the first that fails. `last` is what `NODE` held when
    /// this process last read or wrote it.
    async fn perform(
        &self,
        mut last: Option<NodeFile>,
        actions: Vec<Action>,
        mut wire: Option<&mut Wire<'_, E>>,
    ) -> Next {
        let mut did = false;
        for action in actions {
            let done = match action {
                Action::Say(event) => {
                    if let Some(tells) = &self.tells {
                        tells(&event);
                    }
                    self.env.trace(event);
                    continue;
                }
                // D-309: a node without a socket has nobody to say it to.
                Action::Send(to, packet) => {
                    if let Some(wire) = &wire {
                        wire.send(to, packet).await;
                    }
                    continue;
                }
                Action::Tell(told) => {
                    if let Some(wire) = &mut wire {
                        wire.tell(told).await;
                    }
                    continue;
                }
                Action::Look => return Next::Event(Event::Found(self.look().await)),
                Action::Run(store) => return Next::Began(Began::Runs(store)),
                Action::End(why) => return Next::Began(Began::Ends(why)),
                Action::Write(node) => {
                    let written = self.write_beside_nothing(last.as_ref(), &node).await;
                    if let (Ok(()), Some(wire)) = (&written, &mut wire) {
                        wire.becomes(&node);
                    }
                    last = Some(node);
                    written
                }
                Action::RemoveEngine(store) => self.remove_engine(last.as_ref(), store).await,
                Action::MakeEngine(store) => self.make_engine(last.as_ref(), store).await,
                Action::MarkLost(store) => self.mark_lost(last.as_ref(), store).await,
            };
            if let Err(failure) = done {
                return Next::Event(Event::Failed(failure));
            }
            did = true;
        }
        if did {
            Next::Event(Event::Done)
        } else {
            Next::Waits
        }
    }

    /// What stands on the disk now.
    pub async fn look(&self) -> Found {
        let found = self.found().await;
        found.unwrap_or_else(|error| Found::Unreadable(error.to_string()))
    }

    async fn found(&self) -> io::Result<Found> {
        let data = inventory_dir(&self.engine.dir);
        let fs = self.env.fs();
        let listed = match fs.sync_left_behind(data).await {
            Ok(()) => fs.read_dir(data).await,
            Err(error) => Err(error),
        };
        let names = match listed {
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Found::NoDirectory),
            listed => listed?,
        };
        let node = self.node().await?;
        Ok(Found::There {
            node: node.map_or(NodeSays::Missing, NodeSays::Read),
            engine: self.engines(&names).await?,
        })
    }

    /// What `NODE` says, or `None` where there is none.
    async fn node(&self) -> io::Result<Option<Read>> {
        let path = inventory_dir(&self.engine.dir).join(FILE);
        let options = OpenOptions::new().read(true);
        let file = match self.env.fs().open(&path, options).await {
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            file => file?,
        };
        let size = usize::try_from(file.size().await?).map_err(io::Error::other)?;
        let bytes = file.read_at(0, size).await?;
        Ok(Some(file::read(&bytes, self.variant)))
    }

    /// What stands under the engine's name among `names`.
    async fn engines(&self, names: &[std::path::PathBuf]) -> io::Result<EngineSays> {
        let base = &self.engine.dir;
        let engine = base.file_name().unwrap_or_default().to_string_lossy();
        let mut says = EngineSays::default();
        for name in names {
            let name = name.file_name().unwrap_or_default().to_string_lossy();
            if !name.starts_with(&*engine) {
                continue;
            }
            let Some(generation) = generation_of(base, &name) else {
                says.others = true;
                continue;
            };
            let dir = generation_dir(base, generation);
            let marker = marker_bytes(&self.env, &dir).await?;
            let newest = Marker::of_under(marker.as_deref(), self.variant.marker());
            if generation == FIRST_GENERATION {
                says.first = Some(EngineDir {
                    marker: marker.map(|bytes| bytes.to_vec()),
                    bare: self.contents(&dir).await?.is_empty(),
                });
            } else {
                says.others = true;
            }
            if says.newest.as_ref().is_none_or(|(of, _)| *of < generation) {
                says.newest = Some((generation, newest));
            }
        }
        Ok(says)
    }

    /// The names in an engine's directory, less those that stand there before the engine is opened.
    async fn contents(&self, dir: &Path) -> io::Result<Vec<std::path::PathBuf>> {
        let names = self.env.fs().read_dir(dir).await;
        let mut names = names.map_err(|error| error_while("engine", error))?;
        names.retain(|name| !name.to_str().is_some_and(before_the_engine));
        Ok(names)
    }

    /// Whether `NODE` is still what this process last saw there. If not, a disk was mounted over
    /// it or taken away, and nothing may be touched.
    async fn still_mine(&self, last: Option<&NodeFile>) -> Result<(), Failure> {
        let there = self.node().await.map_err(failure)?;
        if there == last.cloned().map(Read::Whole) {
            Ok(())
        } else {
            Err(Failure::NotMine)
        }
    }

    /// Writes `next` into `NODE`, where `last` stands: beside it, synced, then renamed, with the
    /// directory synced after. This alone writes the file.
    pub async fn write(&self, last: Option<&NodeFile>, next: &NodeFile) -> Result<(), Failure> {
        self.still_mine(last).await?;
        let bytes = next.encode();
        if file::read(&bytes, Variant::Correct) != Read::Whole(next.clone()) {
            return Err(Failure::Disk(format!("NODE has no way to say {next:?}")));
        }
        let put = self.put(bytes).await;
        put.map_err(|error| failure(error_while("writing NODE", error)))?;
        self.env.trace(TraceEvent::NodeWritten {
            node: next.node,
            cluster: next.cluster,
            store: next.store,
            run: next.run.count,
            state: match next.standing {
                Standing::Member => "member",
                Standing::Joining(order) => order.as_str(),
            },
            rebuilt: next.rebuilt,
            known: next.peers.keys().copied().collect(),
            counts: next.peers.values().map(|peer| peer.count).collect(),
            stores: next.peers.values().map(|peer| peer.store).collect(),
        });
        Ok(())
    }

    /// [`Disk::write`] for a node whose process saw `last` there. Where it saw nothing, an engine that
    /// stands there by now has come with another disk, and no `NODE` is written beside it.
    // D-310
    async fn write_beside_nothing(
        &self,
        last: Option<&NodeFile>,
        next: &NodeFile,
    ) -> Result<(), Failure> {
        if last.is_none() && self.there_now(None).await? != EngineSays::default() {
            return Err(Failure::NotMine);
        }
        self.write(last, next).await
    }

    async fn put(&self, bytes: Vec<u8>) -> io::Result<()> {
        let data = inventory_dir(&self.engine.dir);
        let fs = self.env.fs();
        let new = data.join(FILE_NEW);
        let options = OpenOptions::new().write(true).create(true).truncate(true);
        let file = fs.open(&new, options).await?;
        file.write_at(0, Bytes::from(bytes)).await?;
        file.sync().await?;
        fs.rename(&new, &data.join(FILE)).await?;
        fs.sync_dir(data).await
    }

    /// What stands under the engine's name now, at a node whose `NODE` is still the one of `last`. A
    /// disk can have been mounted since the start's look, over the directory or the engine's own.
    async fn there_now(&self, last: Option<&NodeFile>) -> Result<EngineSays, Failure> {
        self.still_mine(last).await?;
        // An error of the system is one, and says nothing of whose disk it is.
        match self.found().await.map_err(failure)? {
            Found::There { engine, .. } => Ok(engine),
            _ => Err(Failure::NotMine),
        }
    }

    /// Takes everything out of the engine that the node of `last` began to make for `store`. The
    /// marker goes behind all the rest, and says until then whose engine it is and that nobody
    /// may open it. So a crash anywhere leaves an engine that the next start knows for its own.
    pub async fn remove_engine(&self, last: Option<&NodeFile>, store: u64) -> Result<(), Failure> {
        if self.variant != Variant::RemovesByPath {
            match self.there_now(last).await?.own(store, self.variant) {
                Own::None => return Ok(()),
                Own::Cut | Own::Whole => {}
                Own::Foreign => return Err(Failure::NotMine),
            }
        }
        self.empty(store).await.map_err(failure)
    }

    async fn empty(&self, store: u64) -> io::Result<()> {
        let (fs, dir) = (self.env.fs(), &self.engine.dir);
        let contents = self.contents(dir).await?;
        if !contents.is_empty() {
            mark_store_joining(&self.env, dir, store).await?;
            for name in contents {
                fs.remove_file(&dir.join(name)).await?;
            }
            fs.sync_dir(dir).await?;
        }
        // The names in their order backwards: the marker before the format's record.
        for name in fs.read_dir(dir).await?.into_iter().rev() {
            fs.remove_file(&dir.join(name)).await?;
        }
        fs.sync_dir(dir).await
    }

    /// Makes the engine of `store` for the node of `last`, where none is or a bare one of its own:
    /// the format's record, the mark that it is being made, what it begins with, and last the whole
    /// mark. It looks whose engine is there directly before the first of these.
    pub async fn make_engine(&self, last: Option<&NodeFile>, store: u64) -> Result<(), Failure> {
        if self.variant != Variant::RemovesByPath {
            self.bare(last, store).await?;
        }
        let made = self.make(store).await;
        made.map_err(|error| failure(error_while("making the store's engine", error)))
    }

    /// Whether no engine is there, or a bare one that the node of `last` began for `store`.
    async fn bare(&self, last: Option<&NodeFile>, store: u64) -> Result<(), Failure> {
        let there = self.there_now(last).await?;
        let bare = there.first.as_ref().is_none_or(|engine| engine.bare);
        if bare && matches!(there.own(store, self.variant), Own::None | Own::Cut) {
            Ok(())
        } else {
            Err(Failure::NotMine)
        }
    }

    /// Makes for `store`, which takes the place of a lost one, what the loss has left of it: an engine's
    /// directory with the format's record and the mark of one that was cut off while it was made, and
    /// nothing else. That mark is one of a loss, so nobody ever opens this engine. Once `NODE` says
    /// `member` each start finds a lost one, and its server builds another beside it, as after any loss.
    /// Where it stands already, the same comes of it.
    // D-319
    pub async fn mark_lost(&self, last: Option<&NodeFile>, store: u64) -> Result<(), Failure> {
        self.bare(last, store).await?;
        let marked = match self.variant {
            Variant::ReplacedOpensFresh => self.make(store).await,
            _ => self.begun(store).await,
        };
        marked.map_err(|error| failure(error_while("marking the store's engine as lost", error)))
    }

    async fn make(&self, store: u64) -> io::Result<()> {
        let (env, dir) = (&self.env, &self.engine.dir);
        self.begun(store).await?;
        let (engine, _) = Engine::open(env.clone(), self.engine.clone()).await?;
        if let Some(first) = self.first.clone() {
            engine.write(first, true).await?;
        }
        engine.retire().await;
        drop(engine);
        mark_store(env, dir, Some(store)).await
    }

    /// The format's record, and the mark that the engine of `store` is being made.
    async fn begun(&self, store: u64) -> io::Result<()> {
        let (env, dir) = (&self.env, &self.engine.dir);
        match check_format(env, dir).await? {
            Verdict::Fresh(fresh) => record_numbered_format(env, fresh)
                .await
                .map_err(|error| error_while("recording the store's format", error))?,
            Verdict::Recorded { checked, .. } if checked.version() == NUMBERED_FORMAT => {}
            Verdict::Recorded { .. } | Verdict::Damaged => {
                return Err(io::Error::other(
                    "the engine's format is not that of a store with a number",
                ));
            }
        }
        mark_store_joining(env, dir, store).await
    }
}

/// What an error of the system is to a start.
fn failure(error: io::Error) -> Failure {
    match error.kind() {
        io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded => {
            Failure::NoRoom(error.to_string())
        }
        _ => Failure::Disk(error.to_string()),
    }
}

#[cfg(test)]
#[path = "disk_tests.rs"]
mod tests;
