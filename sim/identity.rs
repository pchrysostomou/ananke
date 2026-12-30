//! Nodes that know who they are (ananke#43): their disks as an `init` that has ended leaves them,
//! and a start that goes by what is there.
// D-306

use std::io;

use ananke_env::{Environment, Network, Rng};
use ananke_shard::identity::{
    self, Began, Configured, Disk, Identity, Named, NodeFile, Peer, Run, Standing, State, Variant,
    Wire,
};
use ananke_shard::server::{self, Range, ServerConfig, initial_state};

/// The number of the cluster in these runs.
pub const CLUSTER: u64 = 0x5f3a_9c0d_11e2_b7a4;

/// The digest of the configuration that founded it. Nothing computes one yet.
pub const FOUNDING: u32 = 0x1a2b_3c4d;

/// The number of node `id`'s first store.
#[must_use]
pub fn store(id: u64) -> u64 {
    0x91ab_03c2_d4e5_f600 + id
}

/// What `NODE` says at the node of `config` once its cluster is founded. Each of the three has the
/// same list: the first store of each.
#[must_use]
pub fn member(config: &ServerConfig) -> NodeFile {
    let three = config.servers.iter();
    let three = three.filter(|(id, _)| config.bootstrap.contains(id));
    let peer = |at: String, id| Peer {
        count: 1,
        store: store(id),
        run: Run::default(),
        at,
    };
    NodeFile {
        node: config.id.0,
        cluster: CLUSTER,
        store: store(config.id.0),
        count: 1,
        run: Run::default(),
        standing: Standing::Member,
        rebuilt: false,
        founding: FOUNDING,
        peers: three
            .map(|(id, at)| (id.0, peer(at.to_string(), id.0)))
            .collect(),
        gave_up: Vec::new(),
    }
}

/// The disk of the node of `config`. Its engine begins with the first state of the cluster where the
/// node is one of the three, and with nothing elsewhere.
fn disk<E: Environment>(env: E, config: &ServerConfig, variant: Variant) -> Disk<E> {
    let system = [Range::root(), Range::meta()].into_iter();
    let ranges: Vec<Range> = system.chain(config.ranges.iter().cloned()).collect();
    let is = Identity::new(config, member(config), variant).expect("three nodes with addresses");
    let first = config
        .bootstrap
        .contains(&config.id)
        .then(|| initial_state(&config.bootstrap, &is.founders(), &ranges, &ranges).0);
    Disk::new(env, config.engine.clone(), first, variant)
}

/// Gives the node of `config` its engine and then its `NODE`, as the end of an `init` leaves them.
///
/// # Errors
///
/// The disk's.
pub async fn found<E: Environment>(env: E, config: &ServerConfig) -> io::Result<()> {
    found_by(env, config, Variant::Correct).await
}

/// [`found`], by `variant`.
///
/// # Errors
///
/// The disk's.
pub async fn found_by<E: Environment>(
    env: E,
    config: &ServerConfig,
    variant: Variant,
) -> io::Result<()> {
    let node = member(config);
    let disk = disk(env, config, variant);
    let written = match disk.make_engine(None, node.store).await {
        Ok(()) => disk.write(None, &node).await,
        Err(why) => Err(why),
    };
    written.map_err(|why| io::Error::other(format!("{why:?}")))
}

/// A process of the node of `config`: the look at its disk, and the server behind it if one is to run.
pub async fn process<E: Environment>(env: E, config: ServerConfig, variant: Variant) {
    let is = Configured {
        node: config.id.0,
        founding: FOUNDING,
        three: [1, 2, 3],
    };
    let random = u32::try_from(env.rng().below(1 << 32)).unwrap_or_default();
    let mut state = State::new(is, random, variant);
    let began = disk(env.clone(), &config, variant).begin(&mut state).await;
    // An error of either is in the trace.
    let _ = match (began, state.node().cloned()) {
        (Began::Runs(Some(_)), Some(node)) => identity::run(env, config, node, variant, None).await,
        (Began::Runs(_), _) => server::run(env, config).await,
        _ => Ok(()),
    };
}

/// [`process`] of a node that hears the others and its operator while it waits, so three of them can
/// found a cluster. Its file's `[cluster]` has the digest `founding`. Its server goes on with the socket on
/// which it waited, as the program's does.
// D-309, D-310
pub async fn founder<E: Environment>(
    env: E,
    config: ServerConfig,
    founding: u32,
    variant: Variant,
) {
    let is = Configured {
        node: config.id.0,
        founding,
        three: [1, 2, 3],
    };
    let blank = Wire::<E>::blank(is.node, founding);
    let (Ok(who), Ok(sock)) = (
        Identity::new(&config, blank, variant),
        env.net().bind(config.listen).await,
    ) else {
        return;
    };
    let sock = Named::node(env.clone(), sock, who.clone());
    let random = u32::try_from(env.rng().below(1 << 32)).unwrap_or_default();
    let mut state = State::new(is, random, variant);
    let disk = disk(env.clone(), &config, variant);
    let mut wire = Wire::new(env.clone(), &sock, who);
    let began = disk.begin_at(&mut state, &mut wire).await;
    // An error of either is in the trace.
    let _ = match (began, state.node().cloned()) {
        (Began::Runs(Some(_)), Some(node)) => {
            identity::run(env, config, node, variant, Some(sock)).await
        }
        (Began::Runs(_), _) => {
            drop(sock);
            server::run(env, config).await
        }
        _ => Ok(()),
    };
}
