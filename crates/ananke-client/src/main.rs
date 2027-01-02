//! `ananke-client` writes, reads or deletes one key (D-300). Its exit code says how it ended. The standard
//! output has one line, and for `get` that is the value and nothing else, so that a script can use it. Every
//! other end is told on the standard error output.

use std::io::{self, Write};
use std::net::SocketAddr;
use std::num::NonZeroU64;
use std::process::ExitCode;
use std::time::Duration;

use ananke_client::{Client, ClientConfig, Failed, PATIENCE};
use ananke_env::{NO_ADDRESS, RealEnv};
use ananke_raft::types::ServerId;
use bytes::Bytes;
use clap::{Parser, Subcommand};

/// `get` found no value. A wrong call ends with 2, which is clap's own code for it.
const NO_SUCH_KEY: u8 = 1;
/// It has not happened, and it will not.
const NOT_DONE: u8 = 3;
/// A write was sent and has no answer.
const UNKNOWN: u8 = 4;

const EXIT_CODES: &str = "Exit codes:
  0  done
  1  get: the key has no value
  2  a wrong call
  3  not done: it has not happened, and it will not
  4  unknown: a write was sent and has no answer. It can have happened, and it can still happen.
     Read the key before you write again, since the write could then happen twice";

#[derive(Parser)]
#[command(
    name = "ananke-client",
    version,
    about = "Writes, reads or deletes a key of ananke"
)]
#[command(after_help = EXIT_CODES)]
struct Cli {
    /// The nodes, as in the part [cluster.nodes] of their file: 1=127.0.0.1:7101,2=127.0.0.1:7102
    #[arg(long, value_name = "NUMBER=ADDRESS", value_delimiter = ',', value_parser = node, required = true)]
    nodes: Vec<(ServerId, SocketAddr)>,
    /// The number of the nodes' cluster, as `ananke-server init` and a node's log print it. A node of another
    /// one does nothing then. Without it the client goes by the cluster of the node that answers first
    #[arg(long, value_name = "NUMBER")]
    cluster: Option<NonZeroU64>,
    /// An address of this machine to listen on for the answers. The nodes have to reach it. Without it nobody has to
    /// reach this machine: the answers come on the connections that the client has made to the nodes
    #[arg(long, default_value_t = NO_ADDRESS, hide_default_value = true)]
    bind: SocketAddr,
    /// How many seconds it may take
    #[arg(long, default_value_t = PATIENCE.as_secs(), value_parser = clap::value_parser!(u64).range(1..=3600))]
    timeout: u64,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Write VALUE under KEY. Both are text, and one that begins with a dash needs -- before it
    Put { key: String, value: String },
    /// Write the value of KEY and a line's end on the standard output
    Get { key: String },
    /// Delete KEY
    Delete { key: String },
}

fn node(text: &str) -> Result<(ServerId, SocketAddr), String> {
    let (id, addr) = text.split_once('=').ok_or("it has no '='")?;
    let id = id.parse().map_err(|_| format!("{id:?} is no number"))?;
    let addr = addr
        .parse()
        .map_err(|_| format!("{addr:?} is no address with a port"))?;
    Ok((ServerId(id), addr))
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    let mut config = ClientConfig::new(cli.bind, cli.nodes);
    config.patience = Duration::from_secs(cli.timeout);
    // Every node of `ananke-server node` goes by its file NODE.
    config.named = true;
    config.cluster = cli.cluster;
    let ended = RealEnv::run(|env| async move {
        let client = Client::new(env, config).await;
        let mut client = client.map_err(|error| format!("not done: {}: {error}", cli.bind))?;
        let ended = match cli.command {
            Command::Put { key, value } => {
                client.put(key.into(), value.into()).await.map(|()| None)
            }
            Command::Delete { key } => client.delete(key.into()).await.map(|()| None),
            Command::Get { key } => client.get(key.into()).await.map(Some),
        };
        Ok::<_, String>(ended)
    });
    let failed = |code: u8, why: &dyn std::fmt::Display| {
        let _ = writeln!(io::stderr(), "{why}");
        ExitCode::from(code)
    };
    match ended {
        // It is done, also where nobody reads the line.
        Ok(Ok(None)) => {
            let _ = print(Bytes::from_static(b"done"));
            ExitCode::SUCCESS
        }
        Ok(Ok(Some(Some(value)))) => match print(value) {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => failed(
                NOT_DONE,
                &format!("not done: the value cannot be written: {error}"),
            ),
        },
        Ok(Ok(Some(None))) => failed(NO_SUCH_KEY, &"the key has no value"),
        Ok(Err(why @ Failed::NotDone(_))) => failed(NOT_DONE, &why),
        Ok(Err(why @ Failed::Unknown)) => failed(UNKNOWN, &why),
        Err(why) => failed(NOT_DONE, &why),
    }
}

fn print(value: Bytes) -> io::Result<()> {
    let mut out = io::stdout().lock();
    out.write_all(&value)?;
    out.write_all(b"\n")?;
    out.flush()
}
