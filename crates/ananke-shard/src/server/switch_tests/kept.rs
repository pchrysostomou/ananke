//! What the `apply` task keeps of the meta range's records from one entry to the next
//! ([`meta::Kept`]), beside what the range's store holds.
// D-NNN

use ananke_env::sim::Refused;

use super::*;

/// The entry that the records in memory are of, if there are any. They are compared with those
/// that `store` holds.
pub(super) async fn index_of_the_kept(
    applier: &ServerApplier<SimEnv>,
    store: &Arc<RaftStore<SimEnv>>,
) -> Option<Index> {
    let (at, kept) = lock(&applier.meta_records).as_ref()?.held();
    let now = store.engine().snapshot();
    let stored = meta::records(store.engine(), &now).await.expect("a walk");
    assert_eq!(kept, stored, "the records in memory after entry {at}");
    Some(at)
}

/// Entries of every kind go by, one job for each, and after each the records in memory are those
/// that the store holds, and are of that entry. A batch that the disk refuses leaves none in
/// memory, and neither another store nor another index gets those of this one, also where the
/// first entry behind an install changes no record.
#[test]
fn what_is_kept_of_the_meta_range_is_what_its_store_holds() {
    let mut sim = Sim::new(slow_disk());
    let node = sim.add_node();
    ran(&mut sim, node, |env| async move {
        let command = |command: Command| Payload::Command(command.encode());
        let update = |descriptors| command(Command::MetaUpdate { descriptors });
        let payloads = [
            update(vec![told(5, b"k0", b"k9", 1)]),
            Payload::Noop,
            Payload::Config(plain(&[1, 2, 3])),
            // Asked of the wrong range, so it writes nothing but the index.
            command(Command::Refill { node: 1, run: 1 }),
            update(vec![told(5, b"k0", b"k5", 5), told(6, b"k5", b"k9", 5)]),
            // Older than what stands there, so it wins nothing.
            update(vec![told(7, b"k2", b"k3", 2)]),
            update(vec![told(7, b"k2", b"k3", 7)]),
            update(vec![told(6, b"k5", b"k9", 8)]),
        ];
        let entry = |(index, payload)| Entry {
            term: TERM,
            index,
            payload,
        };
        let log: Vec<Entry> = (1..).zip(payloads).map(entry).collect();
        let job = |entry: &Entry| ApplyJob {
            range: META_RANGE,
            work: ApplyWork::Entries(vec![entry.clone()]),
        };
        let (last, before) = log.split_last().expect("eight entries");
        let (_host, applier) = replica(&env, 1, &Range::meta(), log.clone(), &Queue::new()).await;
        let store = lock(&applier.stores)[&META_RANGE].clone();
        for entry in before {
            applier.run(job(entry)).await;
            assert_eq!(store.applied(), entry.index);
            let kept = index_of_the_kept(&applier, &store).await;
            assert_eq!(kept, Some(entry.index), "after {entry:?}");
        }

        let (_, elsewhere) = replica(&env, 2, &Range::meta(), Vec::new(), &Queue::new()).await;
        let other = lock(&elsewhere.stores)[&META_RANGE].clone();
        let kept = || meta::Kept::new(&store, 7, BTreeMap::new());
        let correct = RangeVariants::correct();
        assert!(kept().of(&store, 7, correct).is_some());
        assert!(kept().of(&store, 11, correct).is_none(), "an install came");
        assert!(kept().of(&other, 7, correct).is_none(), "another store");
        // An install brought the replica to 11, and entry 12 changes no record.
        let mut behind = kept();
        behind.passes(12);
        assert!(
            behind.of(&store, 12, correct).is_none(),
            "an entry behind an install"
        );

        let log: fn(&Path) -> bool = |path| path.extension() == Some("wal".as_ref());
        env.fs().refuse_next(Refused::Sync { kept: 0 }, log);
        applier.run(job(last)).await;
        assert_eq!(store.applied(), 7, "the disk refused the batch");
        assert_eq!(index_of_the_kept(&applier, &store).await, None);
    });
}
