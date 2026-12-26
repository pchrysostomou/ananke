//! What a range's leader answers a node that asks whether the range dropped its replica, and
//! what a node answers once it has collected a replica of its own (SHARD.md §7, Q27): the
//! host's part of a collection.
//!
//! Server 1 is the node under test throughout, with one range, [`X`]. A test about what the
//! leader holds steps the core by hand and gives the host one local input at a time, as the
//! `raft` task would. A test about order runs that task.
// D-166, D-195

use ananke_env::RangeRemovedCause;
use ananke_env::sim::{Sim, SimConfig, SimEnv, TraceRecord};

use super::*;
use crate::install::tests::{on_a_node, on_a_node_with_a_disk};
use crate::invariants::{Fold, folded};

pub(super) type Sock = <<SimEnv as Environment>::Net as Network>::Socket;

/// The range server 1 holds, over the user keys `k0` to `k9`.
pub(super) const X: RangeId = RangeId(2);

/// The node every collector's read here is about, unless a test says otherwise.
const ASKER: u64 = 3;

/// The client whose own reads and writes run beside a collection.
const CLIENT: u64 = 9;

/// The node that answers a collector whomever it names.
const ANSWERS_NAMED: RangeVariants =
    RangeVariants::of(&[RangeVariant::CollectionAnswersNamedAsker]);

/// The node whose lease answers a collector.
const ANSWERS_BY_LEASE: RangeVariants = RangeVariants::of(&[RangeVariant::LeaseAnswersACollector]);

pub(super) fn servers(ids: &[u64]) -> Vec<ServerId> {
    ids.iter().copied().map(ServerId).collect()
}

pub(super) fn plain(voters: &[u64]) -> Configuration {
    Configuration::of(&servers(voters))
}

fn joint(voters: &[u64], new_voters: &[u64]) -> Configuration {
    Configuration {
        new_voters: Some(servers(new_voters)),
        ..plain(voters)
    }
}

/// X's descriptor at `generation`, with `voters`.
pub(super) fn described(generation: u64, voters: &[u64]) -> RangeDescriptor {
    RangeDescriptor {
        range: X,
        start: user_key(b"k0"),
        end: user_key(b"k9"),
        generation,
        voters: servers(voters),
        state: RangeState::Live,
    }
}

/// Where node `id` listens.
pub(super) fn at(id: u64) -> SocketAddr {
    format!("10.0.0.{id}:7000").parse().expect("an address")
}

pub(super) async fn listening(env: &SimEnv, id: u64) -> Sock {
    env.net().bind(at(id)).await.expect("a bind")
}

/// Every message that reaches `sock` within 50 simulated milliseconds, decoded.
async fn heard(env: &SimEnv, sock: &Sock) -> Vec<RangedResponse> {
    let until = env.clock().now() + Duration::from_millis(50);
    let mut heard = Vec::new();
    loop {
        let next = pin!(sock.recv());
        let over = pin!(env.clock().sleep_until(until));
        match race(env, next, over).await {
            Either::Left(message) => {
                let (from, bytes) = message.expect("a message");
                assert_eq!(from, at(1), "server 1 answers");
                heard.push(RangedResponse::decode(bytes).expect("an answer decodes"));
            }
            Either::Right(()) => return heard,
        }
    }
}

/// Server 1's host, holding X at `held` with index 1 applied, and the `apply` task that shares
/// its tables. A second passes first, so that no promise [`leading`] took holds a lease.
pub(super) async fn server_one(
    env: &SimEnv,
    held: &RangeDescriptor,
    local: &Queue<Local>,
) -> (ServerHost<SimEnv>, ServerApplier<SimEnv>) {
    let (store, _) = RaftStore::open_dir(
        env.clone(),
        EngineConfig::new(PathBuf::from("/n1")),
        KeyPrefix::group(X.get()),
    )
    .await
    .expect("the store opens");
    let mut writes = WriteBatch::new();
    writes.put(store.prefix().descriptor_key(), held.encode());
    store.apply(1, writes).await.expect("an apply");
    env.clock().sleep(Duration::from_secs(1)).await;
    server_over(env, 1, held, store, local).await
}

/// The host of server `id`, holding the one range that `held` describes in `store`, whose entries
/// are of term 1, and the `apply` task that shares its tables.
pub(super) async fn server_over(
    env: &SimEnv,
    id: u64,
    held: &RangeDescriptor,
    store: RaftStore<SimEnv>,
    local: &Queue<Local>,
) -> (ServerHost<SimEnv>, ServerApplier<SimEnv>) {
    let range = held.range;
    let applied = Applied {
        index: store.applied(),
        term: 1,
        config: Configuration::of(&held.voters),
    };
    let applier = ServerApplier {
        env: env.clone(),
        id: ServerId(id),
        sock: Arc::new(listening(env, id).await),
        stores: Arc::new(Mutex::new([(range, Arc::new(store))].into())),
        replicas: Arc::new(Mutex::new(
            [(range, Arc::new(Mutex::new(Replica::new())))].into(),
        )),
        local: local.clone(),
        snaps: Queue::new(),
        engine_dir: PathBuf::from(format!("/n{id}")),
        node_variants: NodeVariants::correct(),
        range_variants: RangeVariants::correct(),
        cores: Variants::default(),
        descriptors: Arc::new(Mutex::new([(range, held.clone())].into())),
        applied: Arc::new(Mutex::new([(range, applied)].into())),
        id_block: 8,
        raft: RaftConfig::default(),
        switching: Arc::default(),
        marks: Marks::default(),
        configured: Arc::default(),
    };
    let host = ServerHost {
        env: env.clone(),
        id: applier.id,
        sock: applier.sock.clone(),
        addrs: BTreeMap::new(),
        peer_lookup: None,
        quiet: None,
        local: local.clone(),
        stores: applier.stores.clone(),
        left_records: Mutex::default(),
        replicas: applier.replicas.clone(),
        jobs: Queue::new(),
        answers: Queue::new(),
        snaps: applier.snaps.clone(),
        ranges: Vec::new(),
        initial: held.voters.clone(),
        raft: applier.raft.clone(),
        variants: applier.cores,
        node: applier.node_variants,
        range_variants: applier.range_variants,
        gaps: Mutex::new(Gaps::default()),
        descriptors: applier.descriptors.clone(),
        led: Mutex::new(BTreeMap::new()),
        meta: Queue::new(),
        ids: Arc::new(Mutex::new(IdBlocks::new(1))),
        refill_at: 0,
        applied: applier.applied.clone(),
        placeholders: Arc::default(),
        on_a_reseed: false,
        switching: applier.switching.clone(),
    };
    (host, applier)
}

fn config() -> RaftConfig {
    RaftConfig {
        range: X.get(),
        ..RaftConfig::default()
    }
}

/// `core` elected in the term after its own by the pre-votes and votes of `by`. The wait of a
/// server that starts in a term above 0 is over by then (D-215).
fn elected(core: Raft, by: &[u64]) -> Raft {
    let mut core = core.promised_nothing();
    let term = core.term() + 1;
    core.step(Input::Campaign);
    let granted = true;
    for message in [
        Message::PreVoteResponse { term, granted },
        Message::RequestVoteResponse { term, granted },
    ] {
        for &from in by {
            core.step(Input::Message {
                from: ServerId(from),
                message: message.clone(),
                now: 0,
            });
        }
    }
    assert_eq!((core.role(), core.term()), (Role::Leader, term));
    core
}

/// Server `from`'s answer to an append `term`'s leader sent at `sent` by its clock: it holds
/// the log through `through`.
fn holds(term: Term, through: Index, sent: u64) -> Message {
    Message::AppendEntriesResponse {
        term,
        success: true,
        prev_index: through,
        match_index: through,
        hint: 0,
        echo: sent,
        local: sent,
        incarnation: 1,
        refused: false,
        reseeded: false,
    }
}

fn acknowledged(core: &mut Raft, from: u64, through: Index, sent: u64) -> Vec<Output> {
    let message = holds(core.term(), through, sent);
    core.step(Input::Message {
        from: ServerId(from),
        message,
        now: sent,
    })
}

fn change(core: &mut Raft, voters: &[u64]) {
    let outputs = core.step(Input::Change(servers(voters)));
    let refused = outputs
        .iter()
        .any(|output| matches!(output, Output::Rejected { .. }));
    assert!(!refused, "the change to {voters:?} is accepted");
}

/// Server 1's core of X, leading term 1 under `voters` with its no-op at 1 committed on
/// server 2's answer, and applied.
fn leading(voters: &[u64]) -> Raft {
    let fresh = Raft::new(ServerId(1), plain(voters), config(), 7);
    let mut core = elected(fresh, &voters[1..]);
    acknowledged(&mut core, 2, 1, 1);
    core.step(Input::Applied(1));
    assert_eq!((core.commit(), core.applied()), (1, 1));
    core
}

/// The leader of `{1, 2}` as it adds [`ASKER`], a learner still: no entry of the log names it.
fn adding() -> Raft {
    let mut core = leading(&[1, 2]);
    change(&mut core, &[1, 2, ASKER]);
    assert_eq!(core.membership(), &plain(&[1, 2]));
    core
}

/// [`adding`] once the learner has caught up: the joint entry, uncommitted at 3, names it on
/// its new side.
fn added() -> Raft {
    let mut core = adding();
    acknowledged(&mut core, ASKER, 2, 1);
    assert_eq!(core.membership(), &joint(&[1, 2], &[1, 2, ASKER]));
    assert_eq!((core.membership_index(), core.commit()), (3, 1));
    core
}

/// The leader of `{1, 2, 3}` as it drops [`ASKER`]: the joint entry, uncommitted at 2, names it
/// on its old side.
fn dropping() -> Raft {
    let mut core = leading(&[1, 2, ASKER]);
    change(&mut core, &[1, 2]);
    assert_eq!(core.membership(), &joint(&[1, 2, ASKER], &[1, 2]));
    assert_eq!((core.membership_index(), core.commit()), (2, 1));
    core
}

/// [`dropping`] with the joint entry committed: `C_new`, uncommitted at 3, names [`ASKER`]
/// nowhere, and only the joint entry is there to apply.
fn dropped() -> Raft {
    let mut core = dropping();
    acknowledged(&mut core, 2, 2, 1);
    assert_eq!(core.membership(), &plain(&[1, 2]));
    assert_eq!((core.membership_index(), core.commit()), (3, 2));
    core
}

/// The `apply` task applies what `core` has committed, and `core` hears of it.
async fn apply_committed(applier: &ServerApplier<SimEnv>, core: &mut Raft) {
    let through = core.commit();
    let entries = (core.applied() + 1..=through)
        .map(|index| core.entry(index).cloned().expect("an entry it holds"))
        .collect();
    applier
        .run(ApplyJob {
            range: X,
            work: ApplyWork::Entries(entries),
        })
        .await;
    core.step(Input::Applied(through));
}

/// The read `asker`'s collector sends about its replica of X.
fn asked_by(asker: u64, seq: u64, command: Command) -> CollectionRead {
    CollectionRead {
        range: X,
        generation: FIRST_GENERATION,
        asker: ServerId(asker),
        request: Request {
            client: collection_client(ServerId(asker)),
            seq,
            command,
        },
    }
}

/// `read` as the `net` task hands it over, from its asker's address.
fn arrived(read: &CollectionRead) -> Local {
    Local::CollectionRead {
        from: at(read.asker.0),
        read: read.clone(),
    }
}

/// A client's request for X from node `from`, under the ordinary tag.
fn request(from: u64, client: u64, seq: u64, command: Command) -> Local {
    Local::Request {
        range: X,
        from: at(from),
        request: Request {
            client,
            seq,
            command,
        },
    }
}

fn answer(client: u64, seq: u64, reply: Reply) -> RangedResponse {
    RangedResponse {
        range: X,
        response: Response { client, seq, reply },
    }
}

/// `value` as a descriptor read answers with it.
fn holding(value: &RangeDescriptor) -> Reply {
    Reply::Outcome(Outcome::Value(Some(value.encode())))
}

/// What a refused collector hears: `NotLeader`, naming nobody.
fn refused(read: &CollectionRead) -> (SocketAddr, RangedResponse) {
    let Request { client, seq, .. } = read.request;
    let nobody = Reply::NotLeader { leader: None };
    (at(read.asker.0), answer(client, seq, nobody))
}

/// What `trace` says server 1 did with each collector's descriptor read of X, in order: the
/// asker, and the number of the read it answered or why it refused.
fn collectors(trace: &[TraceRecord]) -> Vec<(u64, Result<u64, CollectionRefusal>)> {
    trace
        .iter()
        .filter_map(|record| match record.event {
            TraceEvent::RangeCollectionAnswered {
                server: 1,
                range: 2,
                asker,
                seq,
                ..
            } => Some((asker, Ok(seq))),
            TraceEvent::RangeCollectionRefused {
                server: 1,
                range: 2,
                asker,
                cause,
            } => Some((asker, Err(cause))),
            _ => None,
        })
        .collect()
}

/// How many descriptor reads `trace` says were an operator's.
fn operators(trace: &[TraceRecord]) -> usize {
    trace
        .iter()
        .filter(|record| matches!(record.event, TraceEvent::RangeDescriptorRead { .. }))
        .count()
}

fn check_14(trace: &[TraceRecord]) -> Result<(), String> {
    folded(trace).verdict_of(Fold::RemovalProof)
}

/// Check 14's words for an answer to node `asker` while server 1 holds `what`, which names it.
fn answered_while(asker: u64, what: &str) -> Result<(), String> {
    Err(format!(
        "removal proof: server 1 answered node {asker}'s collector for range 2 while {what} \
         names node {asker}"
    ))
}

/// Traces what the `raft` task has traced of `core` before it takes a read, as far as check 14
/// reads it: the configuration in force and the change in flight.
fn traced(env: &SimEnv, core: &Raft) {
    state_membership(env, 1, X, core);
    if let Some(change) = core.change_in_flight() {
        env.trace(TraceEvent::RaftChangeAccepted {
            range: X.get(),
            voters: change.new_voters.iter().map(|voter| voter.0).collect(),
            applied: core.applied(),
            term: core.term(),
        });
    }
}

/// Every answer `host` queued, in order, with whom each goes to.
fn queued(host: &ServerHost<SimEnv>) -> Vec<(SocketAddr, RangedResponse)> {
    std::iter::from_fn(|| host.answers.remove_first(|_| true))
        .map(|(to, bytes)| {
            (
                to,
                RangedResponse::decode(bytes).expect("an answer decodes"),
            )
        })
        .collect()
}

/// The reads `host` holds registered for X, by id, with the node each asks for.
fn registered(host: &ServerHost<SimEnv>) -> Vec<(u64, Option<ServerId>)> {
    let replica = host.replica(X).expect("X is held");
    let state = lock(&replica);
    state
        .reads
        .iter()
        .map(|(&id, waiting)| (id, waiting.asker))
        .collect()
}

/// The read `outputs` says is ready, if any: its index, and whether a lease confirmed it.
fn ready(outputs: &[Output], read: u64) -> Option<(Index, bool)> {
    outputs.iter().find_map(|output| match output {
        Output::ReadReady { id, index, lease } if *id == read => Some((*index, *lease)),
        _ => None,
    })
}

/// `local`, a read, served as the `raft` task serves it: taken by the host, confirmed by the
/// round of heartbeats it starts, which server 2 answers holding the log through `through`, and
/// read out of the store. What reached `asker`.
async fn served(
    env: &SimEnv,
    host: &ServerHost<SimEnv>,
    core: &mut Raft,
    through: Index,
    local: Local,
    asker: &Sock,
) -> Vec<RangedResponse> {
    let input = host.local_input(local, core);
    assert_eq!(queued(host), [], "the read is not refused");
    let Some(input @ Input::Read { id, .. }) = input else {
        panic!("a read is stepped, not {input:?}")
    };
    let outputs = core.step(input);
    assert_eq!(ready(&outputs, id), None, "no lease serves it at once");
    let outputs = acknowledged(core, 2, through, now_nanos(env));
    let (index, lease) = ready(&outputs, id).expect("a majority confirms it");
    host.read_ready(X, id, index, lease)
        .await
        .expect("the store is read");
    heard(env, asker).await
}

/// What a leader holds that names [`ASKER`], that leader, and why it refuses the node's
/// collector.
type Naming = (&'static str, fn() -> Raft, CollectionRefusal);

/// A leader for each thing that can name [`ASKER`].
fn naming() -> [Naming; 4] {
    let named = CollectionRefusal::Named;
    [
        ("a plain configuration", || leading(&[1, 2, ASKER]), named),
        ("a joint one's old side", dropping, named),
        ("a joint one's new side", added, named),
        ("a learner's change", adding, CollectionRefusal::InChange),
    ]
}

/// A leader refuses the read that would prove a node's replica removed while its configuration
/// in force names the node, on either side of a joint one, or its change in flight does. It
/// answers `NotLeader` naming nobody, traces why and registers nothing. The same leader takes
/// the read of node 4, which nothing it holds names.
#[test]
fn a_leader_refuses_a_collector_that_its_configuration_or_its_change_names() {
    let (_, trace) = on_a_node(|env| async move {
        let held = described(1, &[1, 2, ASKER]);
        let (host, _) = server_one(&env, &held, &Queue::new()).await;
        for (seq, (what, leader, cause)) in (1..).zip(naming()) {
            let core = leader();
            let read = asked_by(ASKER, seq, Command::DescribeRange);
            assert_eq!(refusal(&core, &read), Some(cause), "{what}");
            assert_eq!(host.local_input(arrived(&read), &core), None, "{what}");
            assert_eq!(queued(&host), [refused(&read)], "{what}");
            assert!(registered(&host).is_empty(), "{what}");

            let read = asked_by(4, seq, Command::DescribeRange);
            assert_eq!(refusal(&core, &read), None, "{what}");
            let taken = host.local_input(arrived(&read), &core);
            assert!(matches!(taken, Some(Input::Read { .. })), "{what}");
            assert_eq!(queued(&host), [], "{what}");
            let [(id, asker)] = registered(&host)[..] else {
                panic!("{what}: one read is registered")
            };
            assert_eq!(asker, Some(ServerId(4)), "{what}");
            host.answer_read(X, id, Reply::NotLeader { leader: None })
                .await;
        }
    });
    let refusals = naming().map(|(_, _, cause)| (ASKER, Err(cause)));
    assert_eq!(collectors(&trace), refusals);
}

/// The pair of the refusal: [`RangeVariant::CollectionAnswersNamedAsker`] serves the same reads,
/// and check 14 sees each answer and says what the leader held that names the node.
#[test]
fn a_leader_that_answers_a_collector_it_names_trips_check_14() {
    for (what, leader, cause) in naming() {
        let (heard, trace) = on_a_node(move |env| async move {
            let held = described(1, &[1, 2]);
            let (mut host, _) = server_one(&env, &held, &Queue::new()).await;
            host.range_variants = ANSWERS_NAMED;
            let sock = listening(&env, ASKER).await;
            let mut core = leader();
            traced(&env, &core);
            let through = core.commit();
            let read = arrived(&asked_by(ASKER, 1, Command::DescribeRange));
            served(&env, &host, &mut core, through, read, &sock).await
        });
        let client = collection_client(ServerId(ASKER));
        let excluded = holding(&described(1, &[1, 2]));
        assert_eq!(heard, [answer(client, 1, excluded)], "{what}");
        assert_eq!(collectors(&trace), [(ASKER, Ok(1))], "{what}");
        let holds = match cause {
            CollectionRefusal::Named => "its configuration in force",
            _ => "its change in flight",
        };
        assert_eq!(check_14(&trace), answered_while(ASKER, holds), "{what}");
    }
}

/// Gives `core` a lease at `now`: server 2 has answered a heartbeat every twenty milliseconds
/// for a second, with a steady clock, which is past the two windows the drift guard needs.
fn with_a_lease(core: &mut Raft, now: u64) {
    let (beat, through) = (20_000_000, core.commit());
    for beats in (0..50).rev() {
        acknowledged(core, 2, through, now - beats * beat);
    }
    assert!(core.lease_holds(now), "a steady majority keeps the lease");
}

/// The leader holds a lease, and answers a collector only once a majority has acknowledged a
/// round that began after the question (SHARD.md §7). The lease answers every other read at
/// once: an operator's descriptor read, a collector's location read and a client's get.
///
/// The pair is [`RangeVariant::LeaseAnswersACollector`], whose lease answers the collector too.
/// The trace says what each answer rested on.
#[test]
fn a_lease_answers_every_read_but_the_one_that_proves_a_removal() {
    let asked = |range_variants: RangeVariants| {
        let ((), trace) = on_a_node(move |env| async move {
            let held = described(1, &[1, 2, 5]);
            let (mut host, _) = server_one(&env, &held, &Queue::new()).await;
            host.range_variants = range_variants;
            env.clock().sleep(Duration::from_secs(1)).await;
            let now = now_nanos(&env);
            let mut core = leading(&[1, 2, 5]);
            with_a_lease(&mut core, now);
            let key = || Bytes::from_static(b"k5");
            let collector = arrived(&asked_by(ASKER, 1, Command::DescribeRange));
            for (what, local, by_lease) in [
                (
                    "an operator's descriptor read",
                    request(CLIENT, CLIENT, 1, Command::DescribeRange),
                    true,
                ),
                (
                    "a collector's location read",
                    arrived(&asked_by(ASKER, 2, Command::Lookup { key: key() })),
                    true,
                ),
                (
                    "a client's get",
                    request(CLIENT, CLIENT, 2, Command::Get { key: key() }),
                    true,
                ),
                (
                    "a collector's descriptor read",
                    collector,
                    !range_variants.is_correct(),
                ),
            ] {
                let input = host.local_input(local, &core);
                let Some(input @ Input::Read { id, .. }) = input else {
                    panic!("{what} is stepped, not {input:?}")
                };
                assert_eq!(
                    input,
                    Input::Read { id, now, by_lease },
                    "{what} says whether the lease may answer it"
                );
                let outputs = core.step(input);
                let at_once = ready(&outputs, id);
                assert_eq!(at_once, by_lease.then_some((1, true)), "{what}");
                let (index, lease) = at_once.unwrap_or_else(|| {
                    let outputs = acknowledged(&mut core, 2, 1, now);
                    ready(&outputs, id).expect("a majority confirms it")
                });
                host.read_ready(X, id, index, lease)
                    .await
                    .expect("the store is read");
            }
        });
        let mut leases = trace.iter().filter_map(|record| match record.event {
            TraceEvent::RangeCollectionAnswered {
                asker: ASKER,
                lease,
                ..
            } => Some(lease),
            _ => None,
        });
        let answered_by_lease = leases.next();
        assert_eq!(leases.next(), None, "the collector is answered once");
        answered_by_lease
    };
    assert_eq!(asked(RangeVariants::correct()), Some(false));
    assert_eq!(asked(ANSWERS_BY_LEASE), Some(true));
}

/// A leader whose log brings node 4 back refuses 4 before that entry commits, whatever it has
/// applied. It is restored at 10, below two changes that leave 4 out and the joint entry that
/// adds it, so the descriptor it would answer with leaves 4 out at either applied index. With
/// the log one entry shorter it takes the read.
#[test]
fn a_leader_that_holds_the_joint_entry_naming_a_collector_refuses_it_before_it_commits() {
    let log: Vec<Entry> = (11..)
        .zip([
            joint(&[1, 2, 3], &[1, 2, 5]),
            plain(&[1, 2, 5]),
            joint(&[1, 2, 5], &[1, 2, 3]),
            plain(&[1, 2, 3]),
            joint(&[1, 2, 3], &[1, 2, 3, 4]),
        ])
        .map(|(index, config)| Entry {
            term: 1,
            index,
            payload: Payload::Config(config),
        })
        .collect();
    let leader = |entries: usize, applied: Index| {
        let restored = Raft::restore_compacted(
            ServerId(1),
            plain(&[1, 2, 3]),
            config(),
            7,
            1,
            None,
            10,
            1,
            Some(plain(&[1, 2, 3])),
            log[..entries].to_vec(),
            false,
        );
        let mut core = elected(restored, &[2, 3]);
        core.step(Input::Applied(applied));
        assert_eq!((core.commit(), core.applied()), (10, applied));
        core
    };
    let read = asked_by(4, 1, Command::DescribeRange);
    for applied in [10, 12] {
        let holding = leader(5, applied);
        assert_eq!(holding.membership_index(), 15);
        let named = Some(CollectionRefusal::Named);
        assert_eq!(refusal(&holding, &read), named, "{applied}");
        assert_eq!(refusal(&leader(4, applied), &read), None, "{applied}");
    }
}

/// A read that carries another client than its asker's collector is refused, by a leader that
/// would answer the asker and by a core that does not lead, and by the node that answers a
/// collector whomever it names. A location read is no proof and is not held to it.
#[test]
fn a_collection_read_under_another_nodes_client_is_refused() {
    let (_, trace) = on_a_node(|env| async move {
        let (mut host, _) = server_one(&env, &described(1, &[1, 2]), &Queue::new()).await;
        let leader = || leading(&[1, 2]);
        let follower = Raft::new(ServerId(1), plain(&[1, 2]), config(), 7);
        let correct = RangeVariants::correct();
        for (core, range_variants) in [
            (leader(), correct),
            (follower, correct),
            (leader(), ANSWERS_NAMED),
        ] {
            host.range_variants = range_variants;
            let mut read = asked_by(4, 1, Command::DescribeRange);
            assert_eq!(refusal(&core, &read), None);
            read.request.client = collection_client(ServerId(5));
            assert_eq!(refusal(&core, &read), Some(CollectionRefusal::Mismatch));
            assert_eq!(host.local_input(arrived(&read), &core), None);
            assert_eq!(queued(&host), [refused(&read)]);
            assert!(registered(&host).is_empty());

            let key = Bytes::from_static(b"k5");
            read.request.command = Command::Lookup { key };
            assert_eq!(refusal(&core, &read), None);
        }
    });
    let mismatch = (4, Err(CollectionRefusal::Mismatch));
    assert_eq!(collectors(&trace), [mismatch; 3]);
}

/// A core that does not lead refuses a collector's read at the step, as it refuses any other,
/// and what its own configuration says of the asker is not asked: the answer names the leader
/// it knows. The trace says nothing of it.
#[test]
fn a_core_that_does_not_lead_refuses_a_collector_at_the_step() {
    let (_, trace) = on_a_node(|env| async move {
        let held = described(1, &[1, 2, ASKER]);
        let (host, _) = server_one(&env, &held, &Queue::new()).await;
        let mut core = Raft::new(ServerId(1), plain(&[1, 2, ASKER]), config(), 7);
        core.step(Input::Message {
            from: ServerId(2),
            message: Message::AppendEntries {
                term: 1,
                prev_index: 0,
                prev_term: 0,
                entries: Vec::new(),
                commit: 0,
                sent: 1,
                settled: false,
            },
            now: 1,
        });
        assert_eq!(core.leader(), Some(ServerId(2)));

        let read = asked_by(ASKER, 1, Command::DescribeRange);
        let input = host.local_input(arrived(&read), &core);
        assert_eq!(queued(&host), []);
        let outputs = core.step(input.expect("the core is given the read"));
        let [Output::Rejected { leader }] = outputs[..] else {
            panic!("a follower rejects a read, and does not {outputs:?}")
        };
        host.rejected(X, leader);
        let Request { client, seq, .. } = read.request;
        let hint = Reply::NotLeader {
            leader: Some(ServerId(2)),
        };
        assert_eq!(queued(&host), [(at(ASKER), answer(client, seq, hint))]);
        assert!(registered(&host).is_empty());
    });
    assert_eq!(collectors(&trace), []);
}

/// A change that names the asker nowhere keeps nothing from it: the leader answers a node the
/// range dropped earlier while another node catches up, under a joint entry that adds another
/// and under one that drops another, and while a `C_new` is uncommitted. So a change stuck on
/// a dead node keeps no other node's removed replica. The trace holds the answer as it was
/// given, and check 14 passes it.
#[test]
fn a_leader_answers_a_collector_that_its_change_does_not_name() {
    /// The state, the leader in it, and the voters X's descriptor names there.
    type Case = (&'static str, fn() -> Raft, &'static [u64]);
    let cases: [Case; 4] = [
        ("another node catches up", adding, &[1, 2]),
        ("a joint entry adds another", added, &[1, 2]),
        ("a joint entry drops another", dropping, &[1, 2, ASKER]),
        ("C_new drops another, uncommitted", dropped, &[1, 2, ASKER]),
    ];
    for (what, leader, voters) in cases {
        let (through, trace) = on_a_node(move |env| async move {
            let held = described(1, voters);
            let (host, applier) = server_one(&env, &held, &Queue::new()).await;
            let sock = listening(&env, 4).await;
            let mut core = leader();
            let under = core.membership().clone();
            apply_committed(&applier, &mut core).await;
            assert!(core.changing(), "{what}");
            traced(&env, &core);

            let through = core.commit();
            let read = asked_by(4, 1, Command::DescribeRange);
            let heard = served(&env, &host, &mut core, through, arrived(&read), &sock).await;
            let Request { client, seq, .. } = read.request;
            assert_eq!(heard, [answer(client, seq, holding(&held))], "{what}");
            assert_eq!(core.membership(), &under, "{what}: the change still waits");
            assert!(core.changing(), "{what}");
            through
        });
        let given = TraceEvent::RangeCollectionAnswered {
            server: 1,
            range: X.get(),
            asker: 4,
            seq: 1,
            index: through,
            lease: false,
            applied: through,
            generation: Some(1),
            voters: voters.to_vec(),
        };
        let is_given = |record: &&TraceRecord| record.event == given;
        assert_eq!(trace.iter().filter(is_given).count(), 1, "{what}");
        assert_eq!(collectors(&trace), [(4, Ok(1))], "{what}");
        assert_eq!(operators(&trace), 0, "{what}");
        assert_eq!(check_14(&trace), Ok(()), "{what}");
    }
}

/// A change refuses no operator's descriptor read and no collector's location read, though it
/// names the node that sends them: a move polls the first for its whole length, and the second
/// proves nothing. Only the collector's tag makes a read a collector's, so the client id here
/// is one, and the trace keeps the operator's under its own name.
#[test]
fn a_change_refuses_no_operators_read_and_no_location_read() {
    for leader in [adding, added, dropping] {
        let (_, trace) = on_a_node(move |env| async move {
            let held = described(1, &[1, 2, ASKER]);
            let (host, _) = server_one(&env, &held, &Queue::new()).await;
            let sock = listening(&env, ASKER).await;
            let mut core = leader();
            let client = collection_client(ServerId(ASKER));

            let operator = request(ASKER, client, 1, Command::DescribeRange);
            let heard = served(&env, &host, &mut core, 1, operator, &sock).await;
            assert_eq!(heard, [answer(client, 1, holding(&held))]);

            let key = Bytes::from_static(b"k5");
            let location = arrived(&asked_by(ASKER, 2, Command::Lookup { key }));
            let heard = served(&env, &host, &mut core, 1, location, &sock).await;
            let nothing = Reply::Outcome(Outcome::Value(None));
            assert_eq!(
                heard,
                [answer(client, 2, nothing)],
                "a user range locates nothing"
            );
        });
        assert_eq!((operators(&trace), collectors(&trace)), (1, Vec::new()));
    }
}

/// [`ASKER`]'s collector asks X's leader about the replica it holds at `own`, over the network:
/// its location read, answered here as the meta range would, and its descriptor read, which
/// the leader serves. The proof the collector makes of the leader's answer, if it is one.
async fn collected(
    env: &SimEnv,
    host: &ServerHost<SimEnv>,
    core: &mut Raft,
    own: &RangeDescriptor,
    sock: &Sock,
) -> Option<RemovalProof> {
    let mut queries = Queries::new(collection_client(ServerId(ASKER)), 17);
    let received = async || {
        let (from, bytes) = host.sock.recv().await.expect("a message");
        assert_eq!(from, at(ASKER));
        CollectionRead::decode(bytes).expect("a collector's read")
    };
    let silent = RemovalCandidate {
        descriptor: own.clone(),
        node: ServerId(ASKER),
        incarnation: 1,
        last_contact: env.clock().now(),
    };
    let location = queries
        .begin(silent, BTreeSet::from([at(1)]))
        .expect("X is a user range");
    location.send(sock).await;
    let asked = received().await;
    assert_eq!((asked.range, asked.proving()), (META_RANGE, None));
    let located = RangedResponse {
        range: META_RANGE,
        ..answer(asked.request.client, asked.request.seq, holding(own))
    };
    let leader_only = |id| (id == ServerId(1)).then(|| at(1));
    let Some(Observed::Read(confirm)) = queries.observe(at(1), located, leader_only) else {
        panic!("a location is followed by a descriptor read")
    };
    confirm.send(sock).await;
    let asked = received().await;
    assert_eq!((asked.range, asked.proving()), (X, Some(ServerId(ASKER))));

    let through = core.commit();
    let mut heard = served(env, host, core, through, arrived(&asked), sock).await;
    let answered = heard.pop().expect("the leader answers");
    assert!(heard.is_empty(), "once");
    match queries.observe(at(1), answered, leader_only)? {
        Observed::Proof(proof) => Some(proof),
        Observed::Read(_) => panic!("the leader's answer is the last read"),
    }
}

/// The leader answers a node it is dropping once `C_new` is in its log, and until `C_new`
/// applies the answer still names the node, which proves nothing. From then on it proves the
/// removal to the replica that missed it, and to the one that applied it and holds that very
/// descriptor. Check 14 passes the answers, given under a `C_new` that is not committed and
/// under the one that is.
#[test]
fn a_dropped_node_gets_its_proof_only_once_the_leader_has_applied_the_removal() {
    let (_, trace) = on_a_node(|env| async move {
        let before = described(1, &[1, 2, ASKER]);
        let after = described(2, &[1, 2]);
        let (host, applier) = server_one(&env, &before, &Queue::new()).await;
        let sock = listening(&env, ASKER).await;
        let mut core = dropped();
        apply_committed(&applier, &mut core).await;
        assert_eq!((core.membership_index(), core.applied()), (3, 2));
        traced(&env, &core);
        assert_eq!(
            collected(&env, &host, &mut core, &before, &sock).await,
            None,
            "C_new is appended and not applied"
        );

        acknowledged(&mut core, 2, 3, now_nanos(&env));
        apply_committed(&applier, &mut core).await;
        assert_eq!((core.commit(), core.applied()), (3, 3));
        assert_eq!(lock(&host.descriptors)[&X], after);
        for (what, own) in [("missed it", before), ("applied it", after)] {
            let proof = collected(&env, &host, &mut core, &own, &sock).await;
            let proof = proof.unwrap_or_else(|| panic!("a replica that {what} gets a proof"));
            assert_eq!(
                (proof.excluded_at, proof.candidate.descriptor),
                (2, own),
                "{what}"
            );
        }
    });
    let [(ASKER, Ok(_)), (ASKER, Ok(_)), (ASKER, Ok(_))] = collectors(&trace)[..] else {
        panic!("the leader answers {ASKER} each time")
    };
    assert_eq!(check_14(&trace), Ok(()));
}

/// A change of the range, an operator's or a move's, takes back every collector's descriptor
/// read the core still holds and refuses each, whether the change names its asker or not. What
/// the core says of one afterwards answers nobody. Every other read keeps its place: an
/// operator's descriptor read, a collector's location read and a client's get. A move refused
/// at the host makes no change and takes nothing back.
#[test]
fn a_change_takes_back_the_collectors_reads_the_core_still_holds() {
    const OPERATOR: u64 = 8;
    let key = || Bytes::from_static(b"k5");
    let moved = |generation| Command::MoveReplica {
        generation,
        from: ASKER,
        to: 4,
    };
    let voters = vec![1, 2, 4];
    for change in [Command::Change { voters }, moved(FIRST_GENERATION)] {
        let (_, trace) = on_a_node(move |env| async move {
            let held = described(FIRST_GENERATION, &[1, 2, ASKER]);
            let (host, _) = server_one(&env, &held, &Queue::new()).await;
            let mut core = leading(&[1, 2, ASKER]);
            let by_four = asked_by(4, 1, Command::DescribeRange);
            let by_five = asked_by(5, 1, Command::DescribeRange);
            let mut ids = Vec::new();
            for local in [
                arrived(&by_four),
                request(OPERATOR, OPERATOR, 1, Command::DescribeRange),
                arrived(&by_five),
                arrived(&asked_by(6, 1, Command::Lookup { key: key() })),
                request(CLIENT, CLIENT, 1, Command::Get { key: key() }),
            ] {
                let Some(input @ Input::Read { id, .. }) = host.local_input(local, &core) else {
                    panic!("every one of them is a read the core takes")
                };
                assert_eq!(ready(&core.step(input), id), None, "it waits for a round");
                ids.push(id);
            }
            let [four, operator, five, location, client] = ids[..] else {
                panic!("five reads")
            };
            let others = [(operator, None), (location, None), (client, None)];
            let all = [
                (four, Some(ServerId(4))),
                (operator, None),
                (five, Some(ServerId(5))),
                (location, None),
                (client, None),
            ];
            assert_eq!(registered(&host), all);

            let stale = request(OPERATOR, OPERATOR, 2, moved(FIRST_GENERATION + 1));
            assert_eq!(host.local_input(stale, &core), None);
            let refusals = queued(&host);
            assert!(
                matches!(
                    &refusals[..],
                    [(to, answered)] if *to == at(OPERATOR)
                        && matches!(answered.response.reply, Reply::RangeMismatch { .. })
                ),
                "a move of another generation is refused: {refusals:?}"
            );
            assert_eq!(registered(&host), all, "and takes no read back");

            let input = host.local_input(request(OPERATOR, OPERATOR, 3, change), &core);
            assert_eq!(input, Some(Input::Change(servers(&[1, 2, 4]))));
            assert_eq!(queued(&host), [refused(&by_four), refused(&by_five)]);
            assert_eq!(registered(&host), others);

            core.step(input.expect("the change"));
            let outputs = acknowledged(&mut core, 2, 1, now_nanos(&env));
            let mut socks = Vec::new();
            for id in [4, 5, OPERATOR, 6, CLIENT] {
                socks.push(listening(&env, id).await);
            }
            for id in ids {
                let (index, lease) = ready(&outputs, id).expect("the core still names it");
                host.read_ready(X, id, index, lease)
                    .await
                    .expect("the store is read");
            }
            host.read_dropped(X, four).await;
            let mut answers = Vec::new();
            for sock in &socks {
                answers.push(heard(&env, sock).await.len());
            }
            assert_eq!(answers, [0, 0, 1, 1, 1]);
            assert!(registered(&host).is_empty());
        });
        assert_eq!(operators(&trace), 1, "the operator's read is served");
        let voided = Err(CollectionRefusal::Voided);
        assert_eq!(collectors(&trace), [(4, voided), (5, voided)]);
    }
}

/// The node's `answers` task: what the host queued, sent.
fn send_answers(env: &SimEnv, host: &ServerHost<SimEnv>) {
    let (answers, sock) = (host.answers.clone(), host.sock.clone());
    env.spawn("answers", async move {
        while let Some((to, bytes)) = answers.pop().await {
            let _ = sock.send(to, bytes).await;
        }
    });
}

/// Server 1 as a node whose `raft` task runs, over `host` and `core`, the core of the one range
/// that it holds. No tick falls inside a test, so nothing is stepped but what the test sends.
pub(super) fn running(
    env: &SimEnv,
    host: ServerHost<SimEnv>,
    core: Raft,
) -> Node<SimEnv, ServerHost<SimEnv>> {
    let mut cores = Cores::new(host.node);
    let range = lock(&host.stores).keys().copied().next();
    cores.insert(range.expect("the host holds a range"), core);
    let task = TaskConfig {
        id: host.id,
        tick: Duration::from_secs(60),
        variants: host.node,
        cores: ananke_raft::core::Variants::correct(),
        ranges: RangeVariants::correct(),
    };
    Node::new(env.clone(), task, cores, Outbox::new(), host)
}

/// The node answers a collector in the order its core takes the reads and the changes. A read
/// whose round is confirmed while a persist holds the core is answered, and the answer sent,
/// before the change that waited behind the same persist is stepped and accepted. A read asked
/// behind the change is judged against it. And a read the core still holds as a change is
/// stepped is refused there, so the confirmation that comes later answers nobody.
#[test]
fn a_change_held_behind_a_persist_is_stepped_after_the_reads_confirmed_there() {
    let (_, trace) = on_a_node_with_a_disk(|env| async move {
        let held = described(1, &[1, 2, 3]);
        let (local, inbox) = (Queue::new(), Inbox::new(1024));
        let (host, _) = server_one(&env, &held, &local).await;
        send_answers(&env, &host);
        env.clone().spawn("the others", {
            let (env, local, inbox) = (env.clone(), local.clone(), inbox.clone());
            async move {
                let (four, five) = (listening(&env, 4).await, listening(&env, 5).await);
                let step = || env.clock().sleep(Duration::from_micros(10));
                let ask = |asker, seq| {
                    let read = asked_by(asker, seq, Command::DescribeRange);
                    local.push(arrived(&read));
                    read.request.client
                };
                let write = |seq, command| local.push(request(CLIENT, CLIENT, seq, command));
                let voters = vec![1, 2, 3, 4];
                let add_four = Command::Change { voters };
                let confirm = || {
                    let _ = inbox.admit(Received {
                        range: X,
                        from: ServerId(2),
                        sender: at(2),
                        message: holds(1, 1, now_nanos(&env)),
                        bytes: 64,
                        received: env.decision(),
                    });
                };

                // 4's read waits for a round, and then a write's persist holds the core. The
                // round's confirmation waits behind it, and so do the change and 4's next read.
                let client = ask(4, 1);
                step().await;
                let (key, value) = (Bytes::from_static(b"k5"), Bytes::from_static(b"v"));
                write(1, Command::Put { key, value });
                step().await;
                confirm();
                write(2, add_four.clone());
                ask(4, 2);
                let mut answers = heard(&env, &four).await;
                answers.sort_by_key(|answered| answered.response.seq);
                let nobody = Reply::NotLeader { leader: None };
                assert_eq!(
                    answers,
                    [
                        answer(client, 1, holding(&held)),
                        answer(client, 2, nobody.clone())
                    ]
                );

                // 5's read waits for a round as the change is asked again.
                let client = ask(5, 1);
                step().await;
                write(3, add_four);
                step().await;
                confirm();
                assert_eq!(heard(&env, &five).await, [answer(client, 1, nobody)]);
                ask(5, 2);
                step().await;
                confirm();
                assert_eq!(
                    heard(&env, &five).await,
                    [answer(client, 2, holding(&held))],
                    "the change does not name 5, whose next read is answered"
                );
                local.close();
            }
        });
        let mut node = running(&env, host, leading(&[1, 2, 3]));
        node.raft(&inbox, &local).await.expect("the raft task ends");
        assert_eq!(
            node.meters().locals_held,
            2,
            "the change and the read behind it waited for the write's persist"
        );
    });
    let first = |found: &dyn Fn(&TraceEvent) -> bool| {
        trace
            .iter()
            .position(|record| found(&record.event))
            .expect("it is traced")
    };
    let answered = first(&|event| match event {
        TraceEvent::MessageSent { to, payload, .. } if *to == at(4) => {
            RangedResponse::decode(payload.clone()).is_ok_and(|sent| sent.response.seq == 1)
        }
        _ => false,
    });
    let accepted = first(&|event| matches!(event, TraceEvent::RaftChangeAccepted { .. }));
    assert!(
        answered < accepted,
        "answered before the change it is not judged against"
    );
    assert_eq!(
        collectors(&trace),
        [
            (4, Ok(1)),
            (4, Err(CollectionRefusal::InChange)),
            (5, Err(CollectionRefusal::Voided)),
            (5, Ok(2)),
        ]
    );
    assert_eq!(check_14(&trace), Ok(()));
}

/// The range adds node 4 while its leader still holds 4's read. The change takes the read back,
/// so the round that confirms it answers nobody. The pair is
/// [`RangeVariant::CollectionAnswersNamedAsker`], which takes nothing back: the leader answers
/// 4 with a descriptor that leaves out a node its change names, and check 14 sees it do so.
#[test]
fn a_leader_that_keeps_a_read_through_a_change_that_adds_its_asker_trips_check_14() {
    let asked_through_the_change = |range_variants: RangeVariants| {
        let (answers, trace) = on_a_node(move |env| async move {
            let (local, inbox) = (Queue::new(), Inbox::new(1024));
            let held = described(1, &[1, 2, 3]);
            let (mut host, _) = server_one(&env, &held, &local).await;
            host.range_variants = range_variants;
            send_answers(&env, &host);
            let answers: Arc<Mutex<Vec<RangedResponse>>> = Arc::default();
            env.clone().spawn("the others", {
                let (env, local, inbox) = (env.clone(), local.clone(), inbox.clone());
                let answers = answers.clone();
                async move {
                    let four = listening(&env, 4).await;
                    let step = || env.clock().sleep(Duration::from_micros(10));
                    local.push(arrived(&asked_by(4, 1, Command::DescribeRange)));
                    step().await;
                    let voters = vec![1, 2, 3, 4];
                    local.push(request(CLIENT, CLIENT, 1, Command::Change { voters }));
                    step().await;
                    let _ = inbox.admit(Received {
                        range: X,
                        from: ServerId(2),
                        sender: at(2),
                        message: holds(1, 1, now_nanos(&env)),
                        bytes: 64,
                        received: env.decision(),
                    });
                    let heard = heard(&env, &four).await;
                    *lock(&answers) = heard;
                    local.close();
                }
            });
            let mut node = running(&env, host, leading(&[1, 2, 3]));
            node.raft(&inbox, &local).await.expect("the raft task ends");
            std::mem::take(&mut *lock(&answers))
        });
        let [answered] = &answers[..] else {
            panic!("4 is answered once, and not {answers:?}")
        };
        (answered.response.reply.clone(), trace)
    };

    let (reply, trace) = asked_through_the_change(RangeVariants::correct());
    assert_eq!(reply, Reply::NotLeader { leader: None });
    let voided = Err(CollectionRefusal::Voided);
    assert_eq!(collectors(&trace), [(4, voided)]);
    assert_eq!(check_14(&trace), Ok(()));

    let (reply, trace) = asked_through_the_change(ANSWERS_NAMED);
    assert_eq!(reply, holding(&described(1, &[1, 2, 3])));
    assert_eq!(collectors(&trace), [(4, Ok(1))]);
    let added = answered_while(4, "its change in flight");
    assert_eq!(check_14(&trace), added);
}

/// The proof that server 1's own replica of X was dropped, at the generation after the one it
/// holds. The replica last hears its leader now.
pub(super) fn silent(env: &SimEnv, host: &mut ServerHost<SimEnv>) -> RemovalProof {
    let last_contact = env.clock().now();
    let quiet = QuietRanges::silent_since(X, last_contact);
    host.quiet = Some(Arc::new(Mutex::new(quiet)));
    let descriptor = lock(&host.descriptors)[&X].clone();
    RemovalProof {
        excluded_at: descriptor.generation + 1,
        seq: 1,
        candidate: RemovalCandidate {
            descriptor,
            node: host.id,
            incarnation: lock(&host.stores)[&X].incarnation(),
            last_contact,
        },
    }
}

/// A dropped replica is taken for its collection though its log holds the joint entry that
/// begins its removal, or the `C_new` that ends it, above what it has applied. In a range that
/// nobody writes to it stays so: out of the configuration, it is sent nothing but answers to
/// its own, and need never hear that the entry committed.
#[test]
fn a_dropped_replica_is_collected_with_its_removal_unapplied_in_its_log() {
    on_a_node(|env| async move {
        let held = described(1, &[1, 2, 3]);
        let (mut host, _) = server_one(&env, &held, &Queue::new()).await;
        let log: Vec<Entry> = (1..)
            .zip([
                Payload::Noop,
                Payload::Config(joint(&[1, 2, 3], &[2, 3])),
                Payload::Config(plain(&[2, 3])),
            ])
            .map(|(index, payload)| Entry {
                term: 1,
                index,
                payload,
            })
            .collect();
        for commit in [1, 2] {
            let entries: Vec<Entry> = log
                .iter()
                .filter(|entry| entry.index <= commit + 1)
                .cloned()
                .collect();
            let mut core = Raft::new(ServerId(1), plain(&[1, 2, 3]), config(), 7);
            core.step(Input::Message {
                from: ServerId(2),
                message: Message::AppendEntries {
                    term: 1,
                    prev_index: 0,
                    prev_term: 0,
                    entries,
                    commit,
                    sent: 1,
                    settled: false,
                },
                now: 1,
            });
            core.step(Input::Applied(commit));
            assert_eq!(
                (core.membership_index(), core.commit(), core.applied()),
                (commit + 1, commit, commit)
            );
            let proof = Local::RemovalVerified(silent(&env, &mut host));
            assert!(
                matches!(host.local_core(&proof, &core), CoreWork::Hold),
                "the configuration entry at {} is unapplied",
                commit + 1
            );
            let collected = host
                .jobs
                .remove_first(|job| matches!(job.work, ApplyWork::Collect(_)));
            assert!(collected.is_some());
        }
    });
}

/// What the node knew when it asked, it asks again of the proof before it holds the replica's
/// core (SHARD.md §7, step 5). The replica may lead by now or have heard a leader, and it may have
/// another descriptor or be another incarnation, which the proof is not of. Then the core goes on,
/// and nothing is to be deleted.
// D-166
#[test]
fn a_proof_that_its_replica_has_moved_on_from_holds_no_core() {
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Since {
        Nothing,
        ItLeads,
        ItHeardALeader,
        AnotherDescriptor,
        AnotherIncarnation,
    }
    for since in [
        Since::Nothing,
        Since::ItLeads,
        Since::ItHeardALeader,
        Since::AnotherDescriptor,
        Since::AnotherIncarnation,
    ] {
        on_a_node(move |env| async move {
            let (mut host, _) = server_one(&env, &described(1, &[1, 2, 3]), &Queue::new()).await;
            let mut proof = silent(&env, &mut host);
            let mut core = Raft::new(ServerId(1), plain(&[1, 2, 3]), config(), 7);
            match since {
                Since::Nothing => {}
                Since::ItLeads => core = leading(&[1, 2, 3]),
                Since::ItHeardALeader => {
                    let later = env.clock().now().checked_add(Duration::from_millis(1));
                    let quiet = host.quiet.clone().expect("the host has a collector");
                    lock(&quiet).heard(X, later.expect("a time"));
                }
                Since::AnotherDescriptor => {
                    lock(&host.descriptors).insert(X, described(2, &[1, 2, 3]));
                }
                Since::AnotherIncarnation => proof.candidate.incarnation += 1,
            }
            let proof = Local::RemovalVerified(proof);
            let holds = matches!(host.local_core(&proof, &core), CoreWork::Hold);
            let told = host
                .jobs
                .remove_first(|job| matches!(job.work, ApplyWork::Collect(_)));
            let asked = since == Since::Nothing;
            assert_eq!((holds, told.is_some()), (asked, asked), "{since:?}");
        });
    }
}

/// Under `GcBeforeRemovalCommitted` a host asks for the deletion of its replica when the replica
/// has made a configuration durable that leaves its node out, and not before the disk says so. The
/// core is held, and what is to go is the replica as it stands, on no leader's answer. The correct
/// host asks for nothing. Neither does the broken one where the configuration still names the node
/// on one side, where the replica is a learner's, whose descriptor never named the node, or where
/// the range is a system range, which nobody collects.
// D-229
#[test]
fn a_host_collects_on_a_durable_append_under_the_variant_alone() {
    let broken = RangeVariants::of(&[RangeVariant::GcBeforeRemovalCommitted]);
    let member = described(1, &[1, 2, 3]);
    let system = RangeDescriptor {
        range: META_RANGE,
        ..member.clone()
    };
    for (what, variants, held, voters, collects) in [
        ("the removal", broken, &member, plain(&[2, 3]), true),
        (
            "the correct host",
            RangeVariants::correct(),
            &member,
            plain(&[2, 3]),
            false,
        ),
        (
            "a joint entry",
            broken,
            &member,
            joint(&[1, 2, 3], &[2, 3]),
            false,
        ),
        (
            "a learner",
            broken,
            &described(1, &[2, 3]),
            plain(&[2, 3]),
            false,
        ),
        ("a system range", broken, &system, plain(&[2, 3]), false),
    ] {
        let held = held.clone();
        let ((), trace) = on_a_node(move |env| async move {
            let local = Queue::new();
            let (mut host, _) = server_one(&env, &held, &local).await;
            host.range_variants = variants;
            let persist = Persist {
                term: 1,
                vote: None,
                truncate_from: None,
                append: vec![Entry {
                    term: 1,
                    index: 1,
                    payload: Payload::Config(voters.clone()),
                }],
                config: Some((1, voters)),
                compact_to: None,
                settled: false,
            };
            let mut writing = host.persist(held.range, persist);
            let early = std::future::poll_fn(|cx| {
                std::task::Poll::Ready(writing.as_mut().poll(cx).is_ready())
            })
            .await;
            assert!(!early, "{what}: the disk takes time");
            assert_eq!(
                local.count(|_| true),
                0,
                "{what}: asked before it is durable"
            );
            writing.await.expect("the append is durable");
            let asked = local.remove_first(|_| true);
            assert_eq!(asked.is_some(), collects, "{what}");
            let Some(asked) = asked else { return };

            let core = Raft::new(ServerId(1), plain(&[1, 2, 3]), config(), 7);
            assert!(matches!(host.local_core(&asked, &core), CoreWork::Hold));
            let job = host.jobs.remove_first(|_| true).expect("a job");
            let incarnation = lock(&host.stores)[&X].incarnation();
            let order = Collection::Appended {
                descriptor: held.clone(),
                incarnation,
            };
            assert_eq!(order.out_at(), (0, 1), "no answer, and its own generation");
            assert_eq!(job.work, ApplyWork::Collect(order));
        });
        let holds = trace.iter().filter(|record| {
            matches!(record.event, TraceEvent::RangeCollectionHeld { server: 1, range }
                if range == X.get())
        });
        assert_eq!(holds.count(), usize::from(collects), "{what}");
    }
}

/// The host traces where it holds its replica's core to delete it, and where it lets the core
/// go on with nothing deleted. A core that takes no tick owes no election, so the timer check
/// reads both. A proof it does not act on, since the leader was heard after it, holds nothing.
/// A deletion has a record of its own. One whose switch failed stops the node, and has none.
#[test]
fn a_node_traces_where_a_collection_holds_its_core_and_where_it_lets_it_go() {
    let ((), trace) = on_a_node(|env| async move {
        let descriptor = described(1, &[1, 2, 3]);
        let (mut host, _) = server_one(&env, &descriptor, &Queue::new()).await;
        let core = Raft::new(ServerId(1), plain(&[1, 2, 3]), config(), 7);
        let finished = |removed| Local::CollectionFinished {
            range: X,
            result: Ok(removed),
        };

        let proof = Local::RemovalVerified(silent(&env, &mut host));
        assert!(matches!(host.local_core(&proof, &core), CoreWork::Hold));
        assert!(matches!(
            host.local_core(&finished(false), &core),
            CoreWork::Release
        ));

        let later = env.clock().now().checked_add(Duration::from_millis(1));
        let quiet = host.quiet.clone().expect("the host has a collector");
        lock(&quiet).heard(X, later.expect("a time"));
        assert!(matches!(host.local_core(&proof, &core), CoreWork::Step));

        let proof = Local::RemovalVerified(silent(&env, &mut host));
        assert!(matches!(host.local_core(&proof, &core), CoreWork::Hold));
        let failed = Local::CollectionFinished {
            range: X,
            result: Err(std::io::Error::other("the switch failed")),
        };
        assert!(matches!(
            host.local_core(&failed, &core),
            CoreWork::Failed(_)
        ));

        let proof = Local::RemovalVerified(silent(&env, &mut host));
        assert!(matches!(host.local_core(&proof, &core), CoreWork::Hold));
        assert!(matches!(
            host.local_core(&finished(true), &core),
            CoreWork::Remove
        ));
    });
    let holds: Vec<&str> = trace
        .iter()
        .filter_map(|record| match record.event {
            TraceEvent::RangeCollectionHeld {
                server: 1,
                range: 2,
            } => Some("held"),
            TraceEvent::RangeCollectionReleased {
                server: 1,
                range: 2,
            } => Some("let go"),
            _ => None,
        })
        .collect();
    assert_eq!(holds, ["held", "let go", "held", "held"]);
}

/// Once its replica is collected, server 1 answers for X as a node that never held it. A
/// request that waited behind the hold while the deletion ran and one that comes after it both
/// hear `RangeMismatch`, naming nothing. `NotLeader` would say that a replica is being created
/// here (D-195), and would be said for as long as the descriptor or the store stayed in the
/// host's tables. So those are clear before the core goes, and the range's keys are gone from
/// the engine before that.
///
/// The pair is `UnheldLocalDropped`, the node before D-195: the collection is the same, and
/// neither request is answered. A probe asks what the node holds, and hears that it holds
/// nothing from both.
///
/// The trace says that the replica is gone at the switch of its deletion, before all of that
/// (D-167).
#[test]
fn a_request_held_through_a_collection_and_one_after_it_hear_that_no_replica_is_here() {
    let correct = NodeVariants::correct();
    let (answers, told) = asked_through_a_collection(correct);
    let elsewhere = Reply::RangeMismatch {
        descriptors: Vec::new(),
    };
    let probed = answer(CLIENT, 3, Reply::Outcome(Outcome::Value(None)));
    assert_eq!(
        answers,
        [
            answer(CLIENT, 1, elsewhere.clone()),
            answer(CLIENT, 2, elsewhere),
            probed.clone(),
        ]
    );
    assert_eq!(told, [(None, true), (Some(1), false), (Some(2), false)]);

    let dropped = correct.with(NodeVariant::UnheldLocalDropped);
    let (answers, told) = asked_through_a_collection(dropped);
    assert_eq!(answers, [probed]);
    assert_eq!(told, [(None, true)]);
}

/// **A replica's record of the writes that it proposed outlives it, and a later replica of the
/// range has it back** (`ServerHost::left_records`; #327).
///
/// Server 1 leads X and proposes three puts to `k5`, numbers 1 to 3. The next leader's entries take
/// the places of the second and the third in its log, and the commit goes over the second alone.
/// Then the range drops server 1, which collects its replica, and takes it in again later, once X
/// has been split at `k5`: an install makes the new replica. Copies of the puts come where the
/// server has no replica of X, and to the new replica, whose span no longer has the key. Number 1
/// has been committed, and number 3 can be yet, by a server that still has it: their copies meet
/// silence. Number 2 is gone for good, and number 4 never came here: they are refused.
///
/// The pair is `SpanBeforeRecord`, the server before that. It refuses every copy, and the client
/// takes the first refusal for the answer to a write that has taken effect.
// D-NNN
#[test]
fn a_record_of_a_write_outlives_its_replica_and_comes_back_to_a_new_one() {
    let before = RangeVariants::of(&[RangeVariant::SpanBeforeRecord]);
    let cases: [(RangeVariants, &'static [u64]); 2] =
        [(RangeVariants::correct(), &[2, 4]), (before, &[1, 2, 3, 4])];
    for (variants, refuses) in cases {
        on_a_node(move |env| async move {
            let held = described(1, &[1, 2, 3]);
            let (mut host, _) = server_one(&env, &held, &Queue::new()).await;
            host.range_variants = variants;
            let copy = |seq| {
                let put = Command::Put {
                    key: Bytes::from_static(b"k5"),
                    value: Bytes::from(format!("v{seq}")),
                };
                request(CLIENT, CLIENT, seq, put)
            };
            let mismatch = |seq, descriptors| {
                let refusal = Reply::RangeMismatch { descriptors };
                (at(CLIENT), answer(CLIENT, seq, refusal))
            };

            let mut core = leading(&[1, 2, 3]);
            for (seq, index) in [(1, 2), (2, 3), (3, 4)] {
                let proposal = host.local_input(copy(seq), &core).expect("it is proposed");
                core.step(proposal);
                host.local_stepped(X, &core, env.decision());
                assert_eq!((core.last_index(), core.term_at(index)), (index, Some(1)));
                assert!(host.local_input(copy(seq), &core).is_none(), "a copy");
            }
            acknowledged(&mut core, 2, 2, 1);
            assert_eq!(core.commit(), 2, "number 1 is committed, and no other is");
            let entry = |index| Entry {
                term: 2,
                index,
                payload: Payload::Noop,
            };
            core.step(Input::Message {
                from: ServerId(2),
                message: Message::AppendEntries {
                    term: 2,
                    prev_index: 2,
                    prev_term: 1,
                    entries: vec![entry(3), entry(4)],
                    commit: 3,
                    sent: 2,
                    settled: false,
                },
                now: 2,
            });
            let theirs = [core.term_at(3), core.term_at(4)];
            assert_eq!(theirs, [Some(2); 2], "the next leader's entries");
            assert_eq!(core.commit(), 3, "and the first of them is committed");
            assert!(queued(&host).is_empty(), "nothing is answered yet");

            // The collection's switch has taken the store and the descriptor away.
            let store = lock(&host.stores).remove(&X).expect("X's store");
            lock(&host.descriptors).remove(&X);
            let gone = Local::CollectionFinished {
                range: X,
                result: Ok(true),
            };
            assert!(matches!(host.local_core(&gone, &core), CoreWork::Remove));
            assert!(host.replica(X).is_none());
            for seq in 1..=4 {
                host.unheld_local(copy(seq));
            }
            let nothing_here: Vec<_> = refuses
                .iter()
                .map(|&seq| mismatch(seq, Vec::new()))
                .collect();
            assert_eq!(queued(&host), nothing_here, "{variants}: with no replica");

            // The store as the snapshot task opened it, on what the switch wrote.
            let narrowed = RangeDescriptor {
                end: user_key(b"k5"),
                ..described(5, &[1, 2, 3])
            };
            store.restate_after_install(2, None, 31, 30, 30);
            lock(&host.stores).insert(X, store);
            lock(&host.placeholders).insert(X);
            let switched = Local::Snapshot(SnapAnswer::Switched {
                range: X,
                at: Identity {
                    term: 2,
                    last_index: 30,
                    last_term: 2,
                    take: 0,
                },
                config: Box::new(plain(&[1, 2, 3])),
                descriptor: Some(Box::new(narrowed.clone())),
                before: None,
                decided: env.decision(),
            });
            let (core, _) = host.local_insert(&switched).expect("the install creates X");
            for seq in 1..=4 {
                assert!(host.local_input(copy(seq), &core).is_none());
            }
            let out_of_span: Vec<_> = refuses
                .iter()
                .map(|&seq| mismatch(seq, vec![narrowed.encode()]))
                .collect();
            assert_eq!(queued(&host), out_of_span, "{variants}: at the new replica");
        });
    }
}

/// A copy of the client's put to `k5` with number `seq`.
fn put_again(seq: u64) -> Local {
    let put = Command::Put {
        key: Bytes::from_static(b"k5"),
        value: Bytes::from(format!("v{seq}")),
    };
    request(CLIENT, CLIENT, seq, put)
}

/// Gives X up on `host` as the end of a collection does, with `core` as the replica's. What it
/// returns is X's store.
fn give_up(host: &ServerHost<SimEnv>, core: &Raft) -> Option<Arc<RaftStore<SimEnv>>> {
    let store = lock(&host.stores).remove(&X);
    lock(&host.descriptors).remove(&X);
    let gone = Local::CollectionFinished {
        range: X,
        result: Ok(true),
    };
    assert!(matches!(host.local_core(&gone, core), CoreWork::Remove));
    store
}

/// Server 1 leads X and has proposed put number 1 at index 2, which is committed.
fn one_put_committed(env: &SimEnv, host: &ServerHost<SimEnv>) -> Raft {
    let mut core = leading(&[1, 2, 3]);
    let proposal = host.local_input(put_again(1), &core).expect("proposed");
    core.step(proposal);
    host.local_stepped(X, &core, env.decision());
    acknowledged(&mut core, 2, 2, 1);
    assert_eq!(core.commit(), 2, "the put is committed");
    core
}

/// A node keeps the records of the ranges that it gave up last, whatever their ids. Here it has
/// given up as many as it keeps, all with higher ids than X, and then X. The record that goes is the
/// one of the range that it gave up first.
// D-NNN
#[test]
fn the_range_that_is_given_up_last_keeps_its_record() {
    on_a_node(|env| async move {
        let held = described(1, &[1, 2, 3]);
        let (host, _) = server_one(&env, &held, &Queue::new()).await;
        let core = one_put_committed(&env, &host);
        let higher = |by: usize| RangeId(X.0 + by as u64);
        for by in 1..=RECORDS_KEPT {
            let record = [((CLIENT, 99), Places::of((2, 1)))].into();
            lock(&host.left_records).keep(higher(by), record);
        }
        give_up(&host, &core);
        host.unheld_local(put_again(1));
        assert_eq!(
            queued(&host),
            [],
            "a copy of a committed put is not refused"
        );
        let kept = |range| lock(&host.left_records).has(range, (CLIENT, 99));
        assert!(!kept(higher(1)) && kept(higher(2)) && kept(higher(RECORDS_KEPT)));
    });
}

/// A replica that is behind its range knows nothing of an entry that its log has not come to. Here
/// the put is committed, and server 1 gives X up. It gets X back by a snapshot from before the put,
/// and gives it up again before the put is in its log. A copy still gets no refusal.
// D-NNN
#[test]
fn a_record_outlives_a_replica_whose_log_has_not_come_to_the_write() {
    on_a_node(|env| async move {
        let held = described(1, &[1, 2, 3]);
        let (host, _) = server_one(&env, &held, &Queue::new()).await;
        let core = one_put_committed(&env, &host);
        let store = give_up(&host, &core).expect("X's store");
        host.unheld_local(put_again(1));
        assert_eq!(queued(&host), [], "with no replica");
        store.restate_after_install(1, None, 2, 1, 1);
        lock(&host.stores).insert(X, store);
        lock(&host.placeholders).insert(X);
        let switched = Local::Snapshot(SnapAnswer::Switched {
            range: X,
            at: Identity {
                term: 1,
                last_index: 1,
                last_term: 1,
                take: 0,
            },
            config: Box::new(plain(&[1, 2, 3])),
            descriptor: Some(Box::new(held.clone())),
            before: None,
            decided: env.decision(),
        });
        let (core, _) = host.local_insert(&switched).expect("the install creates X");
        assert_eq!((core.first_index(), core.last_index()), (2, 1));
        give_up(&host, &core);
        host.unheld_local(put_again(1));
        assert_eq!(queued(&host), [], "after the replica that was behind");
    });
}

/// A server that proposes a write twice remembers both entries, since the first can commit after
/// all. That takes a server that kept it while two others elected leaders without it. With five
/// voters:
///
/// 1. Server 1 leads term 1 and proposes the put at index 2. It reaches server 3 alone.
/// 2. Server 2 leads term 2 with 4 and 5, and its own entry takes index 2 in server 1's log.
/// 3. Server 1 leads term 3 with 4 and 5. A copy comes, and it proposes the put again, at index 4.
/// 4. Server 3 leads term 4 with 4 and 5. It has the first entry, which commits, and then a split.
///
/// Server 1 has applied the split when another copy comes. The put took effect at index 2, where
/// its second entry never was.
// D-NNN
#[test]
fn a_second_proposal_of_a_write_does_not_make_the_server_forget_the_first() {
    on_a_node(|env| async move {
        let five = [1, 2, 3, 4, 5];
        let held = described(1, &five);
        let (host, _) = server_one(&env, &held, &Queue::new()).await;
        let mut core = elected(Raft::new(ServerId(1), plain(&five), config(), 7), &[2, 3]);
        acknowledged(&mut core, 2, 1, 1);
        acknowledged(&mut core, 3, 1, 1);
        core.step(Input::Applied(1));
        // What the leader of `term` sends to server 1, all of it after index 1.
        let hears = |core: &mut Raft, from, term, entries: &[(Index, Term)], commit| {
            let entry = |&(index, term): &(Index, Term)| Entry {
                term,
                index,
                payload: Payload::Noop,
            };
            core.step(Input::Message {
                from: ServerId(from),
                message: Message::AppendEntries {
                    term,
                    prev_index: 1,
                    prev_term: 1,
                    entries: entries.iter().map(entry).collect(),
                    commit,
                    sent: term,
                    settled: false,
                },
                now: term,
            });
        };
        let proposes = |core: &mut Raft, place: (Index, Term)| {
            let proposal = host.local_input(put_again(1), core).expect("proposed");
            core.step(proposal);
            host.local_stepped(X, core, env.decision());
            assert_eq!((core.last_index(), core.term()), place);
        };
        proposes(&mut core, (2, 1));
        hears(&mut core, 2, 2, &[(2, 2)], 1);
        assert_eq!((core.role(), core.term_at(2)), (Role::Follower, Some(2)));
        for _ in 0..500 {
            if core.role() != Role::Follower {
                break;
            }
            core.step(Input::Tick);
        }
        let granted = true;
        for message in [
            Message::PreVoteResponse { term: 3, granted },
            Message::RequestVoteResponse { term: 3, granted },
        ] {
            for from in [4, 5] {
                core.step(Input::Message {
                    from: ServerId(from),
                    message: message.clone(),
                    now: 3,
                });
            }
        }
        assert_eq!((core.role(), core.term()), (Role::Leader, 3));
        proposes(&mut core, (4, 3));

        hears(&mut core, 3, 4, &[(2, 1), (3, 4), (4, 4)], 4);
        assert_eq!((core.term_at(2), core.commit()), (Some(1), 4));
        let narrowed = RangeDescriptor {
            end: user_key(b"k5"),
            ..described(2, &five)
        };
        lock(&host.descriptors).insert(X, narrowed);
        assert!(host.local_input(put_again(1), &core).is_none());
        assert_eq!(
            queued(&host),
            [],
            "a copy of a committed put is not refused"
        );
    });
}


fn zz_copy(seq: u64) -> Local {
    let put = Command::Put {
        key: Bytes::from_static(b"k5"),
        value: Bytes::from(format!("v{seq}")),
    };
    request(CLIENT, CLIENT, seq, put)
}

/// Gives X up on `host` as a collection does, with `core` as the replica's.
fn zz_given_up(host: &ServerHost<SimEnv>, core: &Raft) -> Option<Arc<RaftStore<SimEnv>>> {
    let store = lock(&host.stores).remove(&X);
    lock(&host.descriptors).remove(&X);
    let gone = Local::CollectionFinished {
        range: X,
        result: Ok(true),
    };
    assert!(matches!(host.local_core(&gone, core), CoreWork::Remove));
    store
}

/// 64 younger ranges were given up before, then X, the oldest id.
#[test]
fn zz_the_range_that_is_given_up_last_keeps_its_record() {
    on_a_node(|env| async move {
        let held = described(1, &[1, 2, 3]);
        let (host, _) = server_one(&env, &held, &Queue::new()).await;
        let mut core = leading(&[1, 2, 3]);
        let proposal = host.local_input(zz_copy(1), &core).expect("proposed");
        core.step(proposal);
        host.local_stepped(X, &core, env.decision());
        acknowledged(&mut core, 2, 2, 1);
        assert_eq!(core.commit(), 2, "the write is committed");
        for younger in 1..=RECORDS_KEPT as u64 {
            let record = [((CLIENT, 99), Places::of((2, 1)))].into();
            lock(&host.left_records).keep(RangeId(X.0 + younger), record);
        }
        zz_given_up(&host, &core);
        host.unheld_local(zz_copy(1));
        assert_eq!(queued(&host), [], "a copy of a committed write is refused");
    });
}

/// The write is committed, X is given up, comes back by a snapshot older than the write, and is
/// given up again before the log reaches the write.
#[test]
fn zz_a_record_outlives_a_replica_whose_log_has_not_reached_the_write() {
    on_a_node(|env| async move {
        let held = described(1, &[1, 2, 3]);
        let (host, _) = server_one(&env, &held, &Queue::new()).await;
        let mut core = leading(&[1, 2, 3]);
        let proposal = host.local_input(zz_copy(1), &core).expect("proposed");
        core.step(proposal);
        host.local_stepped(X, &core, env.decision());
        acknowledged(&mut core, 2, 2, 1);
        assert_eq!(core.commit(), 2, "the write is committed");
        let store = zz_given_up(&host, &core).expect("X's store");
        host.unheld_local(zz_copy(1));
        assert_eq!(queued(&host), [], "with no replica a copy is not refused");
        store.restate_after_install(1, None, 2, 1, 1);
        lock(&host.stores).insert(X, store);
        lock(&host.placeholders).insert(X);
        let switched = Local::Snapshot(SnapAnswer::Switched {
            range: X,
            at: Identity {
                term: 1,
                last_index: 1,
                last_term: 1,
                take: 0,
            },
            config: Box::new(plain(&[1, 2, 3])),
            descriptor: Some(Box::new(held.clone())),
            before: None,
            decided: env.decision(),
        });
        let (core, _) = host.local_insert(&switched).expect("the install creates X");
        assert_eq!((core.first_index(), core.last_index()), (2, 1));
        zz_given_up(&host, &core);
        host.unheld_local(zz_copy(1));
        assert_eq!(queued(&host), [], "a copy of a committed write is refused");
    });
}

/// Five voters. Server 1 proposes the write at (2, 1), which reaches 3 alone. Server 2 leads term 2
/// with 4 and 5, and its entry takes the place at 1. Server 1 leads term 3 with 4 and 5, and does a
/// copy at (4, 3). Server 3 leads term 4 with 4 and 5: the first entry commits, and then a split.
#[test]
fn zz_a_second_proposal_of_a_write_does_not_make_the_server_forget_the_first() {
    on_a_node(|env| async move {
        let five = [1, 2, 3, 4, 5];
        let held = described(1, &five);
        let (host, _) = server_one(&env, &held, &Queue::new()).await;
        let mut core = elected(Raft::new(ServerId(1), plain(&five), config(), 7), &[2, 3]);
        acknowledged(&mut core, 2, 1, 1);
        acknowledged(&mut core, 3, 1, 1);
        core.step(Input::Applied(1));
        let from = |core: &mut Raft, from, term, entries: Vec<(Index, Term)>, commit| {
            let entries = entries
                .into_iter()
                .map(|(index, term)| Entry {
                    term,
                    index,
                    payload: Payload::Noop,
                })
                .collect();
            core.step(Input::Message {
                from: ServerId(from),
                message: Message::AppendEntries {
                    term,
                    prev_index: 1,
                    prev_term: 1,
                    entries,
                    commit,
                    sent: term,
                    settled: false,
                },
                now: term,
            });
        };
        let mut propose = |core: &mut Raft, place: (Index, Term)| {
            let proposal = host.local_input(zz_copy(1), core).expect("proposed");
            core.step(proposal);
            host.local_stepped(X, core, env.decision());
            assert_eq!((core.last_index(), core.term()), place);
        };
        propose(&mut core, (2, 1));
        from(&mut core, 2, 2, vec![(2, 2)], 1);
        assert_eq!((core.role(), core.term_at(2)), (Role::Follower, Some(2)));
        // Its timer runs out, and 4 and 5 grant it term 3.
        for _ in 0..500 {
            if core.role() != Role::Follower {
                break;
            }
            core.step(Input::Tick);
        }
        let granted = true;
        for message in [
            Message::PreVoteResponse { term: 3, granted },
            Message::RequestVoteResponse { term: 3, granted },
        ] {
            for from in [4, 5] {
                core.step(Input::Message {
                    from: ServerId(from),
                    message: message.clone(),
                    now: 3,
                });
            }
        }
        assert_eq!((core.role(), core.term()), (Role::Leader, 3));
        propose(&mut core, (4, 3));
        // The write's first entry is in 3's log and commits.
        from(&mut core, 3, 4, vec![(2, 1), (3, 4), (4, 4)], 4);
        assert_eq!((core.term_at(2), core.commit()), (Some(1), 4), "W is committed at (2, 1)");
        // The split at 4 is applied.
        let narrowed = RangeDescriptor {
            end: user_key(b"k5"),
            ..described(2, &five)
        };
        lock(&host.descriptors).insert(X, narrowed);
        assert!(host.local_input(zz_copy(1), &core).is_none());
        assert_eq!(queued(&host), [], "a copy of a committed write is refused");
    });
}

/// Server 1 hears no leader for long enough, and servers 2 and 3 vote for it.
fn zz_leads(core: &mut Raft) {
    for _ in 0..500 {
        if core.role() != Role::Follower {
            break;
        }
        core.step(Input::Tick);
    }
    let (term, granted) = (core.term() + 1, true);
    for message in [
        Message::PreVoteResponse { term, granted },
        Message::RequestVoteResponse { term, granted },
    ] {
        for from in [2, 3] {
            core.step(Input::Message {
                from: ServerId(from),
                message: message.clone(),
                now: term,
            });
        }
    }
    assert_eq!((core.role(), core.term()), (Role::Leader, term));
}

/// Server 2 leads the next term, and its one entry takes index 2 and all after it in the log.
fn zz_replaced(core: &mut Raft, commit: Index) {
    let term = core.term() + 1;
    core.step(Input::Message {
        from: ServerId(2),
        message: Message::AppendEntries {
            term,
            prev_index: 1,
            prev_term: 1,
            entries: vec![Entry {
                term,
                index: 2,
                payload: Payload::Noop,
            }],
            commit,
            sent: term,
            settled: false,
        },
        now: term,
    });
    assert_eq!((core.role(), core.last_index()), (Role::Follower, 2));
}

fn zz_places(host: &ServerHost<SimEnv>) -> String {
    let replica = host.replica(X).expect("X");
    let state = lock(&replica);
    format!("{:?}", state.proposed.get(&(CLIENT, 1)).expect("a record"))
}

/// How many places one write can have: one for each term that the server leads.
#[test]
fn zz_places_grow_by_one_for_each_term_led_while_the_commit_stands() {
    on_a_node(|env| async move {
        let held = described(1, &[1, 2, 3]);
        let (host, _) = server_one(&env, &held, &Queue::new()).await;
        let mut core = leading(&[1, 2, 3]);
        for led in 1..=50 {
            let proposal = host.local_input(put_again(1), &core).expect("proposed");
            core.step(proposal);
            host.local_stepped(X, &core, env.decision());
            let shown = zz_places(&host);
            assert_eq!(shown.matches('(').count(), led, "{shown}");
            zz_replaced(&mut core, 1);
            zz_leads(&mut core);
            assert_eq!((core.role(), core.commit()), (Role::Leader, 1));
        }
        println!("50 terms led, 50 places: {}", &zz_places(&host)[..90]);
        // The commit passes index 2 alone: every place above it stays.
        zz_replaced(&mut core, 2);
        assert_eq!(core.commit(), 2);
        zz_leads(&mut core);
        let proposal = host.local_input(put_again(1), &core).expect("proposed");
        core.step(proposal);
        host.local_stepped(X, &core, env.decision());
        println!("with the commit at 2: {} places", zz_places(&host).matches('(').count());
    });
}

/// Both entries of a write are gone for good. A snapshot at the second one's place shows that it is,
/// and hides the first one's. The range still has the key, and server 1 leads it.
#[test]
fn zz_a_write_whose_entries_are_gone_for_good_meets_silence_at_a_leader_with_its_key() {
    on_a_node(|env| async move {
        let held = described(1, &[1, 2, 3]);
        let (host, _) = server_one(&env, &held, &Queue::new()).await;
        let mut core = leading(&[1, 2, 3]);
        for _ in 0..2 {
            let proposal = host.local_input(put_again(1), &core).expect("proposed");
            core.step(proposal);
            host.local_stepped(X, &core, env.decision());
            let place = (core.last_index(), core.term());
            println!("proposed at {place:?}");
            zz_replaced(&mut core, 1);
            if place.1 == 1 {
                zz_leads(&mut core);
            }
        }
        let store = give_up(&host, &core).expect("X's store");
        store.restate_after_install(4, None, 5, 4, 4);
        lock(&host.stores).insert(X, store);
        lock(&host.placeholders).insert(X);
        let switched = Local::Snapshot(SnapAnswer::Switched {
            range: X,
            at: Identity {
                term: 4,
                last_index: 4,
                last_term: 4,
                take: 0,
            },
            config: Box::new(plain(&[1, 2, 3])),
            descriptor: Some(Box::new(held.clone())),
            before: None,
            decided: env.decision(),
        });
        let (mut core, _) = host.local_insert(&switched).expect("the install creates X");
        zz_leads(&mut core);
        assert_eq!((core.role(), core.commit(), core.term_at(4)), (Role::Leader, 4, Some(4)));
        println!("the record: {}", zz_places(&host));
        assert!(host.local_input(put_again(1), &core).is_none(), "not proposed");
        assert_eq!(queued(&host), [], "and not answered");
        assert!(host.local_input(put_again(2), &core).is_some(), "another write goes on");
    });
}

/// The `snapshot` task of server 1, which shares the tables of `host` and its one range.
pub(super) fn snapshot_task(
    env: &SimEnv,
    host: &ServerHost<SimEnv>,
    local: &Queue<Local>,
) -> install::Task<SimEnv> {
    let (range, held) = lock(&host.descriptors)
        .first_key_value()
        .map(|(range, held)| (*range, held.clone()))
        .expect("the host holds a range");
    let store = lock(&host.stores)[&range].clone();
    let mut plan = Snapshots::new("/n1", host.id, 4, host.node);
    plan.host(range, vec![store.prefix().span(), held.start..held.end]);
    let mut task = install::Task::new(
        env.clone(),
        host.id,
        host.sock.clone(),
        BTreeMap::new(),
        host.stores.clone(),
        host.raft.clone(),
        host.node,
        PathBuf::from("/n1"),
        host.descriptors.clone(),
        host.applied.clone(),
        plan,
        local.clone(),
        host.snaps.clone(),
        host.placeholders.clone(),
        store,
        false,
        host.range_variants,
        host.switching.clone(),
        install::Installing::default(),
    );
    task.quiet = host.quiet.clone();
    task
}

/// Server 1, a node with `variants`, collects its replica of X on a slow disk. A client's get
/// comes while the deletion runs, and once the replica is gone another, and a probe. What the
/// client heard, by number, and what the trace says of X in order: its removal, as `(None,
/// collected)`, and each request refused for want of a replica, as its number and whether
/// server 1 took X for a range it is creating.
fn asked_through_a_collection(
    variants: NodeVariants,
) -> (Vec<RangedResponse>, Vec<(Option<u64>, bool)>) {
    let (answers, trace) = on_a_node_with_a_disk(move |env| async move {
        let held = described(1, &[1, 2, 3]);
        let local = Queue::new();
        let (mut host, applier) = server_one(&env, &held, &local).await;
        host.node = variants;
        let core = Raft::restore_compacted(
            ServerId(1),
            plain(&[1, 2, 3]),
            config(),
            7,
            1,
            None,
            1,
            1,
            Some(plain(&[1, 2, 3])),
            Vec::new(),
            false,
        );
        let proof = silent(&env, &mut host);
        send_answers(&env, &host);

        let store = lock(&host.stores)[&X].clone();
        let mut snapshot = snapshot_task(&env, &host, &local);
        env.clone()
            .spawn("snapshot", async move { snapshot.run().await });
        env.clone().spawn("apply", {
            let jobs = host.jobs.clone();
            async move { apply(&jobs, &applier, NodeVariants::correct()).await }
        });

        let poll = Duration::from_micros(10);
        // What the engine still held of X's state when the host's table let go of X.
        let left: Arc<Mutex<Option<Option<Bytes>>>> = Arc::default();
        env.clone().spawn("watch", {
            let (env, left) = (env.clone(), left.clone());
            let descriptors = host.descriptors.clone();
            async move {
                while lock(&descriptors).contains_key(&X) {
                    env.clock().sleep(poll).await;
                }
                let version = store.engine().snapshot();
                let key = store.prefix().descriptor_key();
                let found = store.engine().get_at(&key, &version).await;
                *lock(&left) = Some(found.expect("a read"));
            }
        });
        let answers: Arc<Mutex<Vec<RangedResponse>>> = Arc::default();
        env.clone().spawn("client", {
            let (env, local, answers) = (env.clone(), local.clone(), answers.clone());
            let (switching, replicas) = (host.switching.clone(), host.replicas.clone());
            async move {
                let sock = listening(&env, CLIENT).await;
                let ask = |seq, command| local.push(request(CLIENT, CLIENT, seq, command));
                let get = || Command::Get {
                    key: Bytes::from_static(b"k5"),
                };
                local.push(Local::RemovalVerified(proof));
                while !switching.holds(X) {
                    env.clock().sleep(poll).await;
                }
                ask(1, get());
                while lock(&replicas).contains_key(&X) {
                    env.clock().sleep(poll).await;
                }
                ask(2, get());
                ask(3, Command::ProbeReplica);
                let mut heard = heard(&env, &sock).await;
                heard.sort_by_key(|answered| answered.response.seq);
                *lock(&answers) = heard;
                local.close();
            }
        });

        let mut node = running(&env, host, core);
        node.raft(&Inbox::new(1024), &local)
            .await
            .expect("the raft task ends");
        assert_eq!(node.meters().locals_held, 1, "the first get waited");
        assert_eq!(*lock(&left), Some(None), "the keys went before the tables");
        assert!(node.cores().core(X).is_none());
        let host = node.host();
        assert!(lock(&host.stores).is_empty());
        assert!(lock(&host.descriptors).is_empty());
        assert!(lock(&host.replicas).is_empty());
        std::mem::take(&mut *lock(&answers))
    });
    // D-167
    let removed = trace
        .iter()
        .position(|record| matches!(record.event, TraceEvent::RangeRemoved { .. }))
        .expect("X is removed");
    let before = &trace[removed - 1];
    assert!(
        matches!(before.event, TraceEvent::CurrentSwitched { .. })
            && before.at == trace[removed].at,
        "the removal is traced after {before:?}, and not at the switch"
    );
    let told = trace
        .iter()
        .filter_map(|record| match &record.event {
            TraceEvent::RangeRemoved { cause, .. } => {
                Some((None, *cause == RangeRemovedCause::Collected))
            }
            TraceEvent::RangeUnheldAnswered { seq, creating, .. } => Some((Some(*seq), *creating)),
            _ => None,
        })
        .collect();
    (answers, told)
}

/// The files in server 1's checkpoints of X, by their paths under its directory.
async fn checkpoints_of_x(env: SimEnv) -> Vec<PathBuf> {
    let (fs, base) = (env.fs(), Path::new("/n1"));
    let mut files = Vec::new();
    for name in fs.read_dir(base).await.expect("the node's directory") {
        let version = name.to_str().and_then(crate::snapshot::parse_version);
        if version.is_some_and(|(range, _, _)| range == X) {
            let held = fs.read_dir(&base.join(&name)).await.expect("a checkpoint");
            files.extend(held.iter().map(|file| name.join(file)));
        }
    }
    files
}

/// A crash right behind the switch that deletes a collected replica leaves the checkpoint of the
/// replica's last take, a copy of all that the range held, on a node that has left the range. The
/// next start empties it. Nothing else would: a range empties its old checkpoints behind a take of
/// its own, and it takes none on a node that has no replica of it.
///
/// The first run is the whole node's, which makes the replicas. In the second the replica takes a
/// checkpoint and is collected, by the node's own tasks. The third is the whole node's again.
// D-166
#[test]
fn a_start_empties_the_checkpoint_that_a_cut_collection_left() {
    let config = || ServerConfig {
        id: ServerId(1),
        listen: at(1),
        servers: [1, 2, 3].map(|id| (ServerId(id), at(id))).to_vec(),
        ranges: [(X, "k0", "k9"), (RangeId(X.get() + 1), "k9", "m0")]
            .map(|(id, start, end)| Range {
                id,
                start: Bytes::from_static(start.as_bytes()),
                end: Bytes::from_static(end.as_bytes()),
            })
            .to_vec(),
        bootstrap: servers(&[1, 2, 3]),
        raft: RaftConfig::default(),
        engine: EngineConfig::new(PathBuf::from("/n1")),
        inbox_bytes: 1 << 20,
        snapshot_cap: 4,
        id_block: 8,
        refill_at: 2,
        node: NodeVariants::correct(),
        range_variants: RangeVariants::correct(),
    };
    let mut sim_config = SimConfig::new(7);
    sim_config.fs.latency_min = Duration::from_millis(1);
    sim_config.fs.latency_max = Duration::from_millis(2);
    let mut sim = Sim::new(sim_config);
    let node = sim.add_node();
    let runs = |sim: &mut Sim| {
        let env = sim.env(node);
        env.clone().spawn("node", async move {
            run(env, config()).await.expect("the node runs");
        });
        sim.run_for(Duration::from_secs(5));
    };
    let held = |sim: &mut Sim| {
        let (env, found) = (sim.env(node), Arc::new(Mutex::new(None)));
        env.clone().spawn("lists", {
            let found = found.clone();
            async move { *lock(&found) = Some(checkpoints_of_x(env).await) }
        });
        sim.run_for(Duration::from_secs(1));
        let files = lock(&found).take();
        files.expect("the directory is read")
    };
    runs(&mut sim);
    sim.crash(node);
    sim.restart(node);

    let env = sim.env(node);
    env.clone().spawn("collects", async move {
        let prefix = KeyPrefix::group(X.get());
        let opened = EngineConfig::new(PathBuf::from("/n1"));
        let opened = RaftStore::open_dir(env.clone(), opened, prefix.clone()).await;
        let (store, _) = opened.expect("the store opens");
        let own = store.engine().get(&prefix.descriptor_key()).await;
        let own = own.expect("a read").expect("X's replica is there");
        let own = RangeDescriptor::decode(own).expect("a descriptor");
        let put = Command::Put {
            key: Bytes::from_static(b"k1"),
            value: Bytes::from_static(b"1"),
        };
        let entry = Entry {
            term: 1,
            index: store.applied() + 1,
            payload: Payload::Command(put.encode()),
        };
        let local = Queue::new();
        let (mut host, applier) = server_over(&env, 1, &own, store, &local).await;
        for work in [ApplyWork::Entries(vec![entry]), ApplyWork::Take] {
            applier.run(ApplyJob { range: X, work }).await;
        }
        let proof = silent(&env, &mut host);
        host.snaps.push(SnapJob::Collect(Collection::Proven(proof)));
        snapshot_task(&env, &host, &local).run().await;
    });
    let removed = |record: &TraceRecord| matches!(record.event, TraceEvent::RangeRemoved { .. });
    for _ in 0..20_000 {
        if sim.trace().iter().any(removed) {
            break;
        }
        sim.run_for(Duration::from_micros(50));
    }
    assert!(sim.trace().iter().any(removed), "a collection");
    sim.crash(node);
    sim.restart(node);

    let left = held(&mut sim);
    assert!(!left.is_empty(), "the crash leaves the checkpoint's files");
    let started = sim.trace().len();
    runs(&mut sim);
    let departed = |record: &TraceRecord| {
        matches!(&record.event, TraceEvent::RangesRestated { departed, .. }
            if departed.iter().any(|(range, _)| *range == X.get()))
    };
    let trace = sim.trace();
    assert!(
        trace[started..].iter().any(departed),
        "a node that left X starts"
    );
    println!("the crash left {left:?}");
    assert_eq!(held(&mut sim), Vec::<PathBuf>::new());
}

/// A run's collection reads are numbered from the nonce the run drew, which its start states:
/// the first carries the number after it. So a leader's answer says which run of its asker it
/// was given to. Servers 2 and 3 never start, so X's replica hears no leader in either run and
/// each run's collector asks.
#[test]
fn the_first_collection_read_of_a_start_carries_the_number_after_its_run() {
    let mut sim = Sim::new(SimConfig::new(7));
    let node = sim.add_node();
    for starts in 1..=2 {
        if starts > 1 {
            sim.crash(node);
            sim.restart(node);
        }
        let env = sim.env(node);
        env.clone().spawn("node", async move {
            let config = ServerConfig {
                id: ServerId(1),
                listen: at(1),
                servers: [1, 2, 3].map(|id| (ServerId(id), at(id))).to_vec(),
                ranges: vec![Range {
                    id: X,
                    start: Bytes::from_static(b"k0"),
                    end: Bytes::from_static(b"k9"),
                }],
                bootstrap: servers(&[1, 2, 3]),
                raft: RaftConfig::default(),
                engine: EngineConfig::new(PathBuf::from("/n1")),
                inbox_bytes: 1 << 20,
                snapshot_cap: 4,
                id_block: 8,
                refill_at: 2,
                node: NodeVariants::correct(),
                range_variants: RangeVariants::correct(),
            };
            run(env, config).await.expect("the node runs");
        });
        sim.run_for(Duration::from_secs(5));
    }

    let mut stated = None;
    let mut firsts = Vec::new();
    for record in sim.trace() {
        match record.event {
            TraceEvent::RangesRestated { run, .. } => stated = Some(run),
            TraceEvent::MessageSent { payload, .. } => {
                if let Ok(read) = CollectionRead::decode(payload)
                    && let Some(run) = stated.take()
                {
                    assert_eq!(read.asker, ServerId(1));
                    firsts.push((run, read.request.seq));
                }
            }
            _ => {}
        }
    }
    let [first, second] = firsts[..] else {
        panic!("the collector asks in each run: {firsts:?}")
    };
    for (run, seq) in [first, second] {
        assert_eq!(seq, run.wrapping_add(1));
    }
    assert_ne!(first.0, second.0, "the runs draw different nonces");
}
