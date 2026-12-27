//! A leader streams no snapshot from before the last merge of its range (SHARD.md §6).
//!
//! The log behind such a snapshot would lead a server that has no replica of the right range to that
//! merge, and there it would stand still. So the leader takes the snapshot for missing, and its core
//! has a new one taken. The merge's own batch wrote its index into the range's table. A store that
//! came by a snapshot has it from there, and after a start it is read as before.
// D-NNN, D-208

use super::*;
use crate::merge::{Rules, may_send};

impl<E: Environment> Task<E> {
    /// Whether the snapshot of `range` at `index` is from before the last merge that this node has
    /// applied there. Where the table cannot be read the answer is yes, which costs one take. Nothing
    /// is read for a range that has gained no keys by a merge, as its descriptor says.
    pub(super) async fn before_its_merge(
        &self,
        range: RangeId,
        index: Index,
        store: &RaftStore<E>,
    ) -> bool {
        let gained = lock(&self.descriptors)
            .get(&range)
            .is_some_and(|own| own.since != 0);
        if !gained {
            return false;
        }
        let merged = match store.engine().get(&store.prefix().merged_key()).await {
            Ok(None) => None,
            Ok(Some(at)) => match at[..].try_into() {
                Ok(at) => Some(u64::from_be_bytes(at)),
                Err(_) => return true,
            },
            Err(_) => return true,
        };
        !may_send(index, merged, Rules::ALL)
    }
}
