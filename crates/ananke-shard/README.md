# ananke-shard

The range layer of [ananke](https://github.com/pchrysostomou/ananke): the layer that
makes a *node*, not a Raft group, the unit of the system. The keyspace is cut into ranges, each
with a Raft group of its own from `ananke-raft`. A node holds many of them on one socket, one
ticker and one storage engine.

- **On the wire** every message says which range it is of, and one frame carries many.
- **Descriptors** say where each range lies. They are kept in a range as well, and clients
  read them there and remember them.
- **A range can split**, move a replica to another node, and merge with its neighbour, on
  request. A client's write takes effect once, also around a split and a merge.
- **A rebalancer** evens out replicas and leaders, empties a node that is to go, and replaces
  what a lost store held, if your program asks for it.

**A program starts such a node,** `ananke-server` in the repository. It is an alpha, to try and
not for real data. In the simulator the node has run with up to a thousand ranges on ten nodes.
Some faults are known and open:
[RELEASES.md](https://github.com/pchrysostomou/ananke/blob/main/RELEASES.md) lists them. The
design is [SHARD.md](https://github.com/pchrysostomou/ananke/blob/main/docs/SHARD.md).

`ananke-raft` does not depend on this crate and knows no range but as a number.

Licensed under MIT or Apache-2.0, at your option.
