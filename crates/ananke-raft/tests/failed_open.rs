//! A start that meets an error of the disk ends with it, and says nothing of the store: the next start
//! has all that was acknowledged (D-304, ananke#467). Only damage that the store or its engine
//! recognises is lost state.
//!
//! The simulated disk refuses one operation of a start, each in turn, whatever it is
//! ([`SimFs::refuse_after`](ananke_env::sim::SimFs::refuse_after)). `FailedOpenIsLoss` is the server as
//! it was: it takes the same error for the loss of the store, and gives it up for good.

mod support;

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::path::{Path, PathBuf};

use ananke_env::sim::{Sim, SimConfig, SimEnv};
use ananke_env::{Environment, File, FileSystem, NodeId, OpenOptions};
use ananke_raft::apply::{Command, apply_command, user_key};
use ananke_raft::core::{Persist, Variant, Variants};
use ananke_raft::node::{SINGLE_GROUP, Start, StartOrder, start_store};
use ananke_raft::store::{
    KeyPrefix, LostState, Marker, PURPOSE_LOG, RaftStore, mark_store, mark_store_lost, marker,
    marker_path,
};
use ananke_raft::types::{Entry, Payload, ServerId};
use ananke_storage::{EngineConfig, manifest};
use bytes::Bytes;
use support::on_node;

const DIR: &str = "/server";
/// Entries of the store, and how many of them it has applied.
const ENTRIES: u64 = 90;
const APPLIED: u64 = 80;
/// The kinds that the errors of the disk have in turn. A disk that gives `InvalidData` is there because
/// damage has that kind too: a start that goes by the kind takes this error for damage.
const KINDS: [io::ErrorKind; 3] = [
    io::ErrorKind::Other,
    io::ErrorKind::PermissionDenied,
    io::ErrorKind::InvalidData,
];

fn config() -> EngineConfig {
    let mut config = EngineConfig::new(PathBuf::from(DIR));
    config.memtable_bytes = 4096;
    config.segment_bytes = 4096;
    config.allow_head_gap = false;
    config.allow_manifest_fallback = false;
    config.refuse_log_damage = true;
    config.quiesce_on_loss = true;
    config
}

async fn start(env: &SimEnv, variants: Variants) -> Start<SimEnv> {
    let prefix = KeyPrefix::group(SINGLE_GROUP);
    let order = StartOrder::Correct;
    start_store(env, 1, &config(), variants, &prefix, order).await
}

/// All that the server has acknowledged by its store.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Held {
    term: u64,
    vote: Option<ServerId>,
    applied: u64,
    log: Vec<Entry>,
    values: Vec<Option<Bytes>>,
}

async fn held(store: &RaftStore<SimEnv>, log: Vec<Entry>) -> Held {
    let mut values = Vec::new();
    for index in 1..=APPLIED {
        let key = user_key(format!("k{index}").as_bytes());
        values.push(store.engine().get(&key).await.unwrap());
    }
    Held {
        term: store.term(),
        vote: store.vote(),
        applied: store.applied(),
        log,
        values,
    }
}

/// A server's store with tables, a log of several segments and a marker.
async fn build(env: &SimEnv) -> Held {
    let Start::Opened { store, .. } = start(env, Variants::correct()).await else {
        panic!("the first start opens");
    };
    mark_store(env, Path::new(DIR)).await.unwrap();
    let mut log = Vec::new();
    for index in 1..=ENTRIES {
        let command = Command::Put {
            key: Bytes::from(format!("k{index}")),
            value: Bytes::from(vec![b'a' + (index % 26) as u8; 120]),
        };
        let entry = Entry {
            term: 3,
            index,
            payload: Payload::Command(command.encode()),
        };
        log.push(entry.clone());
        let persist = Persist {
            term: 3,
            vote: Some(ServerId(2)),
            truncate_from: None,
            append: vec![entry],
            config: None,
            compact_to: None,
            settled: false,
        };
        store.persist(&persist).await.unwrap();
        if index <= APPLIED {
            let applied = apply_command(&store, index, Some(&command)).await;
            applied.unwrap();
        }
    }
    held(&store, log).await
}

/// A machine with a store, whose process has ended.
fn machine(seed: u64) -> (Sim, NodeId, Held) {
    let mut sim = Sim::new(SimConfig::new(seed));
    let node = sim.add_node();
    let held = on_node(&mut sim, node, |env| {
        Box::pin(async move { build(&env).await })
    });
    sim.kill(node);
    sim.restart(node);
    (sim, node, held)
}

/// How one start ended.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Ended {
    Opened(Held),
    Refused(String),
    Failed(String),
}

/// One start as a server makes it: a refusal marks the store lost before anything else. With `refuse` the
/// disk refuses the operation behind so many others. Says what that was, how the start ended, and what
/// the marker says then.
fn one_start(
    sim: &mut Sim,
    node: NodeId,
    variants: Variants,
    refuse: Option<(u64, io::ErrorKind)>,
) -> (Option<String>, Ended, Marker) {
    on_node(sim, node, move |env| {
        Box::pin(async move {
            if let Some((skip, kind)) = refuse {
                env.fs().refuse_after(skip, kind);
            }
            let started = start(&env, variants).await;
            let refused = env.fs().refused();
            let ended = match started {
                Start::Opened {
                    store, recovered, ..
                } => Ended::Opened(held(&store, recovered.log).await),
                Start::Refused(error) => {
                    let reason = error.to_string();
                    mark_store_lost(&env, Path::new(DIR), &reason)
                        .await
                        .unwrap();
                    Ended::Refused(reason)
                }
                Start::Failed(error) => Ended::Failed(error.to_string()),
            };
            let says = marker(&env, Path::new(DIR)).await.unwrap();
            (refused, ended, says)
        })
    })
}

/// Each operation of a start, refused once. The right server ends with the disk's error, its marker still
/// says that the store is whole, and the next start has everything, also where the machine lost power
/// in between. The server as it was gives up the whole store.
#[test]
fn an_error_of_the_disk_at_a_start_costs_the_start_and_not_the_store() {
    let mut refused = BTreeSet::new();
    let mut given_up: BTreeMap<String, String> = BTreeMap::new();
    let mut failed_as_it_was = BTreeSet::new();
    let mut skip = 0;
    loop {
        let refuse = Some((skip, KINDS[skip as usize % KINDS.len()]));
        let (mut sim, node, whole) = machine(30_400);
        let (what, ended, says) = one_start(&mut sim, node, Variants::correct(), refuse);
        let Some(what) = what else {
            assert_eq!(ended, Ended::Opened(whole), "a start without a refusal");
            break;
        };
        let Ended::Failed(reason) = &ended else {
            panic!("operation {skip}, the {what}: {ended:?}");
        };
        assert!(reason.contains("the disk refused the"), "{what}: {reason}");
        assert_eq!(says, Marker::Whole, "operation {skip}, the {what}");
        if skip % 2 == 0 {
            sim.kill(node);
        } else {
            sim.crash(node);
        }
        sim.restart(node);
        let (_, next, _) = one_start(&mut sim, node, Variants::correct(), None);
        assert_eq!(next, Ended::Opened(whole), "after the {what}");

        // The server as it was, at the same operation of the same store.
        let as_it_was = Variants::of(&[Variant::FailedOpenIsLoss]);
        let (mut sim, node, whole) = machine(30_400);
        let (same, ended, _) = one_start(&mut sim, node, as_it_was, refuse);
        assert_eq!(same.as_ref(), Some(&what), "the same operation");
        sim.kill(node);
        sim.restart(node);
        let (_, next, says) = one_start(&mut sim, node, as_it_was, None);
        match ended {
            Ended::Refused(reason) => {
                assert!(matches!(&next, Ended::Refused(_)), "{what}: {next:?}");
                assert!(matches!(says, Marker::Lost(_)), "{what}: {says:?}");
                given_up.insert(what.clone(), reason);
            }
            Ended::Failed(_) => {
                assert_eq!(next, Ended::Opened(whole), "after the {what}");
                failed_as_it_was.insert(what.clone());
            }
            Ended::Opened(_) => panic!("the start as it was went on after the {what}"),
        }
        refused.insert(what);
        skip += 1;
    }
    println!("{skip} operations of a start, each refused once");
    for (what, reason) in &given_up {
        println!("gave up its store as it was: the {what}: {reason}");
    }
    println!("ended as it was: {failed_as_it_was:?}");
    let some = |ending: &str| refused.iter().filter(|what| what.ends_with(ending)).count();
    for file in ["RAFT-FORMAT", "RAFT-STORE", "CURRENT"] {
        assert!(some(file) >= 2, "{file} is opened and read: {refused:?}");
        assert!(refused.contains(&format!("read of {DIR}/{file}")));
    }
    assert!(some(".sst") >= 6, "two tables at least: {refused:?}");
    assert!(
        some(".wal") >= 4,
        "the log and its new segment: {refused:?}"
    );
    assert!(given_up.keys().any(|what| what.ends_with(".sst")));
    assert!(given_up.keys().any(|what| what.ends_with(".wal")));
    assert!(given_up.contains_key(&format!("read of {DIR}/CURRENT")));
    assert!(given_up.contains_key(&format!("read of {DIR}/RAFT-STORE")));
}

/// What is done to a store by hand, so that it is damaged.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Harm {
    /// A byte in the middle of the file is another one.
    Flipped,
    /// The file is not there.
    Gone,
}

/// Damage of each kind that the store and its engine know is lost state, as before.
#[test]
fn a_store_that_is_damaged_is_still_refused() {
    let numbered = |ending: &'static str| {
        move |names: &[PathBuf]| {
            let mut found: Vec<PathBuf> = names.to_vec();
            found.retain(|name| name.extension().is_some_and(|have| have == ending));
            found.sort();
            found.into_iter().next().expect("one at least")
        }
    };
    type Picks = Box<dyn Fn(&[PathBuf]) -> PathBuf + Send>;
    let in_force = |names: &[PathBuf]| {
        let number = names.iter().filter_map(|n| manifest::manifest_of(n)).max();
        let path = manifest::manifest_path(Path::new(""), number.expect("a manifest"));
        PathBuf::from(path.file_name().expect("a name"))
    };
    let cases: Vec<(&str, Harm, Picks)> = vec![
        ("CURRENT", Harm::Flipped, Box::new(|_| "CURRENT".into())),
        ("CURRENT", Harm::Gone, Box::new(|_| "CURRENT".into())),
        ("manifest", Harm::Flipped, Box::new(in_force)),
        ("manifest", Harm::Gone, Box::new(in_force)),
        ("table", Harm::Flipped, Box::new(numbered("sst"))),
        ("table", Harm::Gone, Box::new(numbered("sst"))),
        ("log", Harm::Flipped, Box::new(numbered("wal"))),
        ("log", Harm::Gone, Box::new(numbered("wal"))),
        ("marker", Harm::Flipped, Box::new(|_| "RAFT-STORE".into())),
    ];
    for (what, harm, picks) in cases {
        let (mut sim, node, _) = machine(30_401);
        on_node(&mut sim, node, move |env| {
            Box::pin(async move {
                let names = env.fs().read_dir(Path::new(DIR)).await.unwrap();
                let path = Path::new(DIR).join(picks(&names));
                if harm == Harm::Gone {
                    env.fs().remove_file(&path).await.unwrap();
                    return;
                }
                let options = OpenOptions::new().read(true).write(true);
                let file = env.fs().open(&path, options).await.unwrap();
                let middle = file.size().await.unwrap() / 2;
                let byte = file.read_at(middle, 1).await.unwrap()[0];
                let other = Bytes::from(vec![byte ^ 1]);
                file.write_at(middle, other).await.unwrap();
                file.sync().await.unwrap();
            })
        });
        for time in ["at once", "at the next start"] {
            let (_, ended, says) = one_start(&mut sim, node, Variants::correct(), None);
            println!("{what}, {harm:?}, {time}: {ended:?}");
            assert!(
                matches!(ended, Ended::Refused(_)),
                "{what} {harm:?}, {time}"
            );
            assert!(matches!(says, Marker::Lost(_)), "{what} {harm:?}, {time}");
            sim.kill(node);
            sim.restart(node);
        }
    }
}

/// A value of the store that is not one is damage that the store itself recognises.
#[test]
fn a_value_that_is_none_is_lost_state() {
    let (mut sim, node, _) = machine(30_402);
    on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let Start::Opened { store, .. } = start(&env, Variants::correct()).await else {
                panic!("opens");
            };
            let prefix = KeyPrefix::group(SINGLE_GROUP);
            let seventh = prefix.key(PURPOSE_LOG, &7u64.to_be_bytes());
            let none = Bytes::from_static(b"none");
            store.engine().put(seventh, none).await.unwrap();
        })
    });
    sim.kill(node);
    sim.restart(node);
    let (_, ended, says) = one_start(&mut sim, node, Variants::correct(), None);
    assert!(matches!(&ended, Ended::Refused(_)), "{ended:?}");
    assert!(matches!(says, Marker::Lost(_)), "{says:?}");
}

/// The mark by which somebody gives a store up that does not open: what `mark_store_lost` is for beside
/// the server's own use. It needs nothing of the store but its directory.
#[test]
fn a_store_that_never_opens_can_be_given_up_by_hand() {
    let (mut sim, node, _) = machine(30_403);
    on_node(&mut sim, node, |env| {
        Box::pin(async move {
            mark_store_lost(&env, Path::new(DIR), "its disk cannot be read")
                .await
                .unwrap();
            assert_eq!(marker_path(Path::new(DIR)), Path::new("/server/RAFT-STORE"));
            let Start::Refused(error) = start(&env, Variants::correct()).await else {
                panic!("a store that was given up is refused");
            };
            let lost = LostState::from_io(&error).expect("lost state");
            assert_eq!(lost.lost_mark.as_deref(), Some("its disk cannot be read"));
        })
    });
}
