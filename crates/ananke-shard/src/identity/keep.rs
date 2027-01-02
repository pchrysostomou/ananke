//! What a node that knows who it is does beside its server ([`keep`]).
// D-311, D-318, D-323

use std::pin::pin;
use std::time::Duration;

use ananke_env::{Clock, Environment, TraceEvent, race};

use super::{Disk, End, Named};

/// How long lies between two writes of `NODE`, and between two questions to one address.
const BEAT: Duration = Duration::from_secs(1);

/// Writes `NODE` for as long as the server runs, and nobody else does. What the socket's book has to say
/// that is not in the file goes there, once a second at most and a new list at once, and is synced; only
/// then the node goes by it ([`Named::wrote`]). While nothing is new it writes nothing. And it asks where the
/// others are, at once and then each second, until each has answered by the same list. A new store that has asked
/// for the place of a lost one gets its answer here, behind the write.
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
        } else {
            let failed = match named.unwritten() {
                Some((last, next)) => {
                    let (last, kept) = (named.kept(&last), named.kept(&next));
                    match disk.write(Some(&last), &kept).await {
                        Ok(()) => {
                            named.wrote(next);
                            None
                        }
                        Err(why) => Some((next.node, End::from(why))),
                    }
                }
                None => None,
            };
            let Some(failed) = failed else {
                // D-323: a new store hears that it has its place once that is on the disk.
                named.decided().await;
                continue;
            };
            failed
        };
        let reason = why.to_string();
        env.trace(TraceEvent::RaftServerFailed { server, reason });
        return why;
    }
}
