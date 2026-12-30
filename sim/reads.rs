//! How many reads may wait on one replica of a run, and what the simulator says of a replica that holds more.
//!
//! A read that nobody takes back, and a leader that keeps the reads it can never confirm, show in nothing but the
//! number of the reads that wait (D-076, D-129). The node traces that number where it rises
//! ([`TraceEvent::RaftReadsOutstanding`]), and each scenario holds it to what its clients can have in flight,
//! [`READS_OUTSTANDING`] in most of them. Until D-295 the node did that itself and traced itself as failed.
//!
//! A node's own setting is another thing: above it the node refuses a read, so the number would stop there and say
//! nothing of a fault. The simulator gives its nodes none ([`NO_BOUND`]), but where a test is about that setting.
// D-295

use ananke_env::TraceEvent;
use ananke_shard::server::READS_OUTSTANDING;

/// The setting of the simulator's nodes, `ServerConfig::reads_outstanding`: they refuse no read for its number.
pub const NO_BOUND: usize = usize::MAX;

/// What `event` says against a server whose clients are the simulator's: that it has failed, or that one of its
/// replicas holds more reads than they can have in flight. The server, and the reason in words.
#[must_use]
pub fn failed(event: &TraceEvent) -> Option<(u64, String)> {
    failed_above(event, READS_OUTSTANDING)
}

/// [`failed`] where `allowed` reads of a range may wait on a server.
#[must_use]
pub fn failed_above(event: &TraceEvent, allowed: usize) -> Option<(u64, String)> {
    match event {
        TraceEvent::RaftServerFailed { server, reason } => Some((*server, reason.clone())),
        TraceEvent::RaftReadsOutstanding {
            server,
            range,
            outstanding,
        } if usize::try_from(*outstanding).expect("small") > allowed => Some((
            *server,
            format!(
                "range {range} holds {outstanding} registered reads, over the {allowed} its clients can have in \
                 flight with it: nothing is answering or refusing them, whether a registration was left behind or \
                 the core is holding reads it cannot confirm"
            ),
        )),
        _ => None,
    }
}
