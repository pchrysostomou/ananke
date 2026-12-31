//! What a node that knows who it is does beside its server ([`keep`]).
// D-311, D-318

use std::pin::pin;
use std::time::Duration;

use ananke_env::{Clock, Environment, TraceEvent, race};

use super::{Disk, End, Named};

/// How long lies between two writes of `NODE`, and between two questions to one address.
const BEAT: Duration = Duration::from_secs(1);

/// Writes `NODE` for as long as the server runs, and nobody else does. What the socket's book has to say
/// that is not in the file goes there, once a second at most and a new list at once, and is synced; only
/// then the node goes by it ([`Named::wrote`]). While nothing is new it writes nothing. And it asks where the
/// others are, at once and then each second, until each has answered by the same list.
///
/// It ends with a write that fails, and where another disk has this node's place. Of that nothing is written, so
/// each start asks anew.
pub(super) async fn keep<E: Environment>(env: &E, named: &Named<E>, disk: &Disk<E>) -> End {
    loop {
        named.asks().await;
        // D-314: a new list does not wait for the second. Until two nodes have it they do not hear each other.
        let beat = pin!(env.clock().sleep(BEAT));
        race(env, beat, pin!(named.new_list())).await;
        let (server, why) = if let Some((node, count)) = named.replaced() {
            (node, End::Replaced(count))
        } else if let Some((last, next)) = named.unwritten() {
            let Err(why) = disk.write(Some(&last), &next).await else {
                named.wrote(next);
                continue;
            };
            (next.node, End::from(why))
        } else {
            continue;
        };
        let reason = why.to_string();
        env.trace(TraceEvent::RaftServerFailed { server, reason });
        return why;
    }
}
