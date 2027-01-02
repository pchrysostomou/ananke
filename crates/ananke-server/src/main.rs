//! `ananke-server` assembles one ananke node from the workspace crates.
//!
//! `node` runs a node with ranges from its file (D-299), `init` founds a cluster of three of them
//! (D-310), and `replace` puts a new disk in the place of a lost one (D-324).
//!
//! Phase 0: the `echo` subcommand runs the toy echo protocol on `RealEnv`, so the
//! code exercised under simulation in `sim/echo.rs` also runs as real processes
//! (SPEC.md §1.6).

use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::process::ExitCode;
use std::time::Duration;

use ananke_env::{Clock, Either, Environment, FileSystem, NO_ADDRESS, OpenOptions, RealEnv, race};
use ananke_server::echo::{self, Echo, Journal, SharedStats, Stats};
use clap::{Args, Parser, Subcommand};

#[derive(Parser)]
#[command(name = "ananke-server", version, about = "One ananke node")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run the Phase 0 echo protocol against a set of peers.
    Echo(EchoArgs),
    /// Run a node from its file. It runs until it cannot go on, and its exit code says why.
    Node {
        /// The file. crates/ananke-server/node.toml is a sample that says what is in it.
        #[arg(long)]
        config: PathBuf,
    },
    /// Found a cluster of three nodes that run and wait. The first of the three takes this order.
    #[command(after_help = ananke_server::init::EXIT_CODES)]
    Init {
        /// The file of the first of the three nodes
        #[arg(long)]
        config: PathBuf,
        /// An address of this machine to listen on for the answer. The node has to reach it. Without it nobody has
        /// to reach this machine: the answer comes on the connection that the command has made to the node.
        #[arg(long, default_value_t = NO_ADDRESS, hide_default_value = true)]
        bind: SocketAddr,
        /// Give up the cluster of this number, since the disk of its first node is gone for good. This
        /// command says when it needs that.
        #[arg(long, value_name = "CLUSTER")]
        give_up: Option<u64>,
        /// How many seconds it waits for something new
        #[arg(long, value_name = "SECONDS", default_value_t = 60, value_parser = clap::value_parser!(u64).range(1..=3600))]
        patience: u64,
    },
    /// Put a new disk in the place of a node's lost one. The node runs on the new disk and waits.
    #[command(after_help = ananke_server::replace::EXIT_CODES)]
    Replace {
        /// The number of the node whose disk is lost. It has to be the one in the file.
        node: u64,
        /// The file of that node
        #[arg(long)]
        config: PathBuf,
        /// An address of this machine to listen on for the answer. The node has to reach it. Without it nobody has
        /// to reach this machine: the answer comes on the connection that the command has made to the node.
        #[arg(long, default_value_t = NO_ADDRESS, hide_default_value = true)]
        bind: SocketAddr,
        #[arg(long, help = ananke_server::replace::DISK_IS_GONE)]
        disk_is_gone: bool,
        /// How many seconds it waits for something new
        #[arg(long, value_name = "SECONDS", default_value_t = 60, value_parser = clap::value_parser!(u64).range(1..=3600))]
        patience: u64,
    },
}

#[derive(Args)]
struct EchoArgs {
    /// Address to bind; peers see it as the sender.
    #[arg(long)]
    listen: SocketAddr,
    /// Peer addresses, comma separated.
    #[arg(long, value_delimiter = ',', required = true)]
    peers: Vec<SocketAddr>,
    /// Seconds to run before reporting and exiting; 0 runs until killed.
    #[arg(long, default_value_t = 3)]
    duration_secs: u64,
    /// Ping interval in milliseconds.
    #[arg(long, default_value_t = 20)]
    interval_ms: u64,
    /// Directory to journal the pings sent in; created if missing.
    #[arg(long)]
    journal: Option<PathBuf>,
    /// Wait for all test peers before timing the run. Use a fresh shared directory for each run:
    /// leftover markers count as ready peers.
    #[arg(long)]
    startup_dir: Option<PathBuf>,
}

fn main() -> ExitCode {
    match Cli::parse().command {
        Command::Echo(args) => run_echo(args),
        Command::Node { config } => ananke_server::node::run(&config),
        Command::Init {
            config,
            bind,
            give_up,
            patience,
        } => ananke_server::init::run(&config, bind, give_up, Duration::from_secs(patience)),
        Command::Replace {
            node,
            config,
            bind,
            disk_is_gone,
            patience,
        } => {
            let patience = Duration::from_secs(patience);
            ananke_server::replace::run(&config, node, bind, disk_is_gone, patience)
        }
    }
}

fn ready_to_publish(stats: &Stats, journal_required: bool) -> bool {
    stats.pongs_received > 0
        && (!journal_required
            || stats
                .journal
                .as_ref()
                .is_some_and(|journal| journal.written > 0))
}

/// In the real-process fixture each node keeps serving while late peers open their
/// journals. A marker certifies a matched pong and, if configured, a journal write.
async fn wait_for_cluster(
    env: &RealEnv,
    directory: &Path,
    config: &Echo,
    stats: &SharedStats,
) -> io::Result<()> {
    let own = PathBuf::from(format!("ready-{}", config.listen));
    let mut expected: Vec<_> = config
        .peers
        .iter()
        .map(|peer| PathBuf::from(format!("ready-{peer}")))
        .collect();
    expected.push(own.clone());
    let deadline = env.clock().now() + Duration::from_secs(30);
    let marker = directory.join(&own);
    let mut published = false;
    loop {
        if !published && ready_to_publish(&echo::lock(stats), config.journal.is_some()) {
            env.fs()
                .open(&marker, OpenOptions::new().write(true).create_new(true))
                .await
                .map_err(|error| {
                    io::Error::new(
                        error.kind(),
                        format!("create {}: {error}", marker.display()),
                    )
                })?;
            published = true;
        }
        let names = env.fs().read_dir(directory).await.map_err(|error| {
            io::Error::new(
                error.kind(),
                format!("read {}: {error}", directory.display()),
            )
        })?;
        let missing: Vec<_> = expected
            .iter()
            .filter(|name| !names.contains(name))
            .collect();
        if published && missing.is_empty() {
            let pongs = echo::lock(stats).pongs_received;
            println!("startup pongs={pongs}");
            return Ok(());
        }
        if env.clock().now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!(
                    "startup timed out in {}: published own marker={published}, missing {missing:?}",
                    directory.display()
                ),
            ));
        }
        env.clock().sleep(Duration::from_millis(20)).await;
    }
}

/// Runs the echo node for the requested time, prints its stats, and exits non-zero if
/// the protocol invariants were violated. A node that ends before that, for example since
/// it cannot listen, ends the program at once, which then says why.
fn run_echo(args: EchoArgs) -> ExitCode {
    RealEnv::run(|env| async move {
        let stats = SharedStats::default();
        let config = Echo {
            listen: args.listen,
            peers: args.peers,
            interval: Duration::from_millis(args.interval_ms),
            incarnation: 0,
            journal: args.journal.map(|dir| Journal {
                dir,
                sync_every: 8,
                rotate_every: 64,
                sync_dir_on_rotate: true,
            }),
        };
        let startup_dir = args.startup_dir;
        let duration = Duration::from_secs(args.duration_secs);
        let node = pin!(echo::node(env.clone(), config.clone(), stats.clone()));
        let observation = pin!(async {
            if let Some(dir) = &startup_dir {
                wait_for_cluster(&env, dir, &config, &stats).await?;
            }
            if duration.is_zero() {
                std::future::pending::<()>().await;
            }
            env.clock().sleep(duration).await;
            Ok::<(), io::Error>(())
        });
        let outcome = match race(&env, node, observation).await {
            Either::Left(error) => Err(error),
            Either::Right(observed) => observed,
        };

        let stats = echo::lock(&stats).clone();
        println!(
            "echo listen={} pings={} pongs={} outstanding={} unknown={} garbage={}",
            args.listen,
            stats.pings_sent,
            stats.pongs_received,
            stats.outstanding(),
            stats.unknown_pongs,
            stats.garbage
        );
        if let Some(journal) = &stats.journal {
            println!(
                "journal found={} found_previous={} valid={} corrupt={} torn={} written={} rotations={}",
                journal.found,
                journal.found_previous,
                journal.valid,
                journal.corrupt,
                journal.torn,
                journal.written,
                journal.rotations
            );
        }
        match outcome
            .map_err(|error| error.to_string())
            .and_then(|()| stats.check())
        {
            Ok(()) => {
                println!("ok");
                ExitCode::SUCCESS
            }
            Err(violation) => {
                println!("violation: {violation}");
                ExitCode::FAILURE
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use ananke_server::echo::JournalStats;
    use clap::CommandFactory;

    /// What the word costs stands in the help before anybody types it.
    // D-324
    #[test]
    fn the_help_of_replace_says_what_the_word_of_a_lost_disk_costs() {
        let mut all = Cli::command();
        let replace = all.find_subcommand_mut("replace").expect("the command");
        let help = replace.render_long_help().to_string();
        let words: Vec<&str> = help.split_whitespace().collect();
        let help = words.join(" ");
        for word in [
            "--disk-is-gone The lost disk is gone for good",
            "is not settled stand still for good then, and only a backup brings them back",
            "0 this node is settled, 1 it refuses",
            "once this command has ended with 0 at the machine of the node that was replaced last",
        ] {
            assert!(help.contains(word), "{word}: {help}");
        }
        assert!(!help.contains("may be replaced now"), "{help}");
        let init = all.find_subcommand_mut("init").expect("the command");
        let help = init.render_long_help().to_string();
        let words: Vec<&str> = help.split_whitespace().collect();
        let first = "for three nodes that have never had data. Where one of them had data before, its disk may \
                     not be mounted";
        assert!(words.join(" ").contains(first), "{help}");
    }

    #[test]
    fn a_startup_marker_requires_a_matched_pong_and_any_configured_journal_write() {
        let mut stats = Stats::default();
        stats.pings_sent = 1;
        stats.unknown_pongs = 1;
        assert!(!ready_to_publish(&stats, false));

        stats.journal = Some(JournalStats {
            written: 1,
            ..JournalStats::default()
        });
        assert!(!ready_to_publish(&stats, true));

        stats.pongs_received = 1;
        assert!(ready_to_publish(&stats, true));
        stats.journal = Some(JournalStats::default());
        assert!(!ready_to_publish(&stats, true));
        stats.journal = None;
        assert!(!ready_to_publish(&stats, true));
        assert!(ready_to_publish(&stats, false));
    }
}
