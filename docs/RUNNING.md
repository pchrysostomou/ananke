# Three nodes by hand

A first look on one machine, and not for real data. It needs Rust. All commands go into one shell, from the root of the
repository, where no directory `three-nodes` may be yet: the commands after `mkdir` would run in the wrong place.
`crates/ananke-server/node.toml` is the sample file and says what each key is for.

```sh
cargo build --release -p ananke-server -p ananke-client
mkdir three-nodes && cd three-nodes
for n in 1 2 3; do
  mkdir data-$n
  sed -e "s/^id = 1/id = $n/" -e "s/data-1/data-$n/" -e "s/^#ballast_mib = .*/ballast_mib = 0/" \
    ../crates/ananke-server/node.toml > node-$n.toml
  ../target/release/ananke-server node --config node-$n.toml 2>> node-$n.log & echo $! > node-$n.pid
done
../target/release/ananke-server init --config node-1.toml
client() { ../target/release/ananke-client --nodes 1=127.0.0.1:7101,2=127.0.0.1:7102,3=127.0.0.1:7103 "$@"; }
client put greeting hello
client get greeting
```

Each node has an empty directory, so it waits until a person founds the cluster. `init` does that, once and for good, at the
node with the smallest number. It says for whom that node waits, and ends once it is a member. The three files need the same
`[cluster]` for it.

Range 2 has all your keys. A node logs when it begins to lead a range, so the last such line names the leader. Kill it: the
other two choose another one, and the client waits for that.

```sh
leader=$(grep -h "RaftLeader.* range: 2," node-*.log | sort | tail -1 | sed "s/.*server: \([0-9]*\),.*/\1/")
kill -9 $(cat node-$leader.pid)
client get greeting
client put greeting "hello again"
```

Start it again, and it catches up. It needs no order for that, since its directory says who it is. If it was away for longer
than the logs of the others reach, it gets a copy of each such range, and the node that makes the copy applies nothing
meanwhile (`snapshot_threshold` in the sample file). If its log shows `RaftSnapshot {` for the same range again and again,
that range is written faster than a copy arrives: raise `snapshot_threshold` and `log_mib` on all nodes, for any of them may
lead next, or slow the writes. It goes on until they slow down. A node that ends by itself says why in its last line, and its
exit code says it too.

Where the writes come faster than the disk takes them, they take longer, and the memory that a node keeps for its tables stays
within `memtable_mib` times five. The log has the warning `EngineFull` when the first one has to wait, and `EngineHasRoom` says
for how long somebody waited.

```sh
../target/release/ananke-server node --config node-$leader.toml 2>> node-$leader.log & echo $! > node-$leader.pid
client get greeting
kill $(cat node-*.pid)
```

`client --help` lists the client's exit codes. After 4, *unknown*, a write may have happened or may still happen: read the key
before you write again. To begin anew, delete the directory `three-nodes`.

## Three machines instead of one

Nobody has to log in yet, and nothing on the way is encrypted. Whoever reaches a node's port can read, write and remove
every key, and give the orders of an operator. So this is only for a network that you trust as you trust the machines on
it. Each file has to say so with `insecure_network = true`, and each start warns of it.

Say that the machines are 10.0.0.1, 10.0.0.2 and 10.0.0.3. This is the file on the second one:

```toml
id = 2
data = "/disk/ananke"
insecure_network = true

[cluster.nodes]
1 = "10.0.0.1:7101"
2 = "10.0.0.2:7101"
3 = "10.0.0.3:7101"
```

- `[cluster.nodes]` is the same in all three: the addresses at which the nodes reach each other. They are numbers, as
  nothing looks a name up.
- `id` and `data` are the machine's own. `data` has to exist, and be empty at first.
- `listen` is for a machine that does not have its own address from `[cluster.nodes]`, as behind a router that passes
  the port on, in a container, or at many cloud providers. `listen = "0.0.0.0:7101"` listens on each address that the
  machine has. The node goes on telling the others the one from `[cluster.nodes]`. A node that listens elsewhere does
  not notice that its own line there is wrong: the logs of the two others say that it cannot be reached.
- *No node needs a way back to itself* by its address in `[cluster.nodes]`, which not every router gives.
- *A firewall* has to let through one port for each node, TCP, from the two other nodes and from each client. A client
  needs none: it dials the nodes, and they answer on its own connections. So it can stand behind a router, and know
  the nodes by other addresses than they know each other by.

Type `init` at the first machine, and give a client the three addresses:
`ananke-client --nodes 1=10.0.0.1:7101,2=10.0.0.2:7101,3=10.0.0.3:7101 put KEY VALUE`.

A node that hears nothing from another one for five seconds ends the connection and dials again. If nobody answers then,
its log has one line with `PeerUnreachable`, and one with `PeerReached` when the other one is back. That comes for a cut
wire, for a machine that is gone, and for a node that stands still for so long.

`PeerConnectionBroken` says, once a minute at most for each node, that a connection to it has broken, and why. One line
comes when another node ends. If it comes again and again and there is no `PeerUnreachable`, the wire loses something on
its way, as one does that lets no large packets through.

## When the log has `RaftReadsFull`

A leader answers a read once a second node has confirmed that it still leads. In that range 4,096 reads wait for this, so
the node refuses each further one and tells its client to ask again. The log has this line once, as it begins. A later line,
`has refused no read of range`, says how many they were. The node is in order and has lost nothing. Mostly one node of the
three was filled again after a loss (its log has `RaftRefused` at the start that found the loss, and `RaftReseeded` at each
start since). Such a node confirms no read of a range until its log has `RaftVotesAgain` for that range. If the other one is
away or slow then, bring that one back. It can also be that this node is far behind with what it has to apply.

## When a node ends with exit code 21

**21: the disk gave an error.** The last line has the system's reason, and at most places of a start also what the node was doing.
It names no file. The node has given nothing up: its store is as it was, and the next start opens it. Put the cause right, and
start the node again. Mostly it is one of these: a file of the store that this user may not read, a limit of open files that is
too low (`ulimit -n`), or a disk that has gone read-only while the node ran.

**One case is different.** Where the log has the warning `RaftRefused` since the node's last start, something in the store was
lost, and the node has given it up. The warning says why. Put the cause right and start the node again: the others fill it, so
keep them running.

**A node that was filled votes again.** At first it takes what the others write and has no vote, so of three nodes both others
have to run. Once it has caught up, the leader of each range tells it that it votes again there, and its log says so:
`RaftVotesAgain`, with the number of the range. Nobody has to do anything for it.

**Another node may be away once the log says "node 3 is settled", and not before.** At that line the others hold nothing
that this node lacks, and it votes in each range. Until then the log says in how many ranges the node still waits, or lacks
what the others hold: "node 3 waits for its word in 41 ranges", once a minute at most. The lines `RaftVotesAgain` are not
enough for that, since the node can lack a range of which its log has said nothing. A node that hears neither of the others
does not know, and says nothing until it does. So look at the last of these lines and at the node's connections first.

**If several nodes end so at the same time,** look for one cause that they share. Nothing is lost by that, unless a log has
`RaftRefused`. Do not empty a directory and do not start a node on a new one: put the cause right first.

**If it is the same each time and the disk itself is broken,** this copy of the data does not come back by a start. As long
as the other nodes are a majority they go on without this one. Keep the disk as it is. The node gets a new one under its old
number: see [what to do when the disk of a node is lost](#when-the-disk-of-a-node-is-lost).

## When a node waits

A node whose directory is empty says so when it starts, and once a minute. It votes for nobody, holds nothing and tells each
client that it has not taken the request. There are two reasons, and only a person can tell them apart.

**The cluster is new.** Start its three nodes, and type `ananke-server init` with the file of the one with the smallest
number. Where the command hears nothing new for a minute it ends with 3, and the founding goes on by itself as soon as all
three run and reach each other. It can be typed again at any time. At a node that is a member it changes nothing and says so.

**The node had data before.** Then its disk is not mounted, or it is a new one. Stop the node and look. With the old disk it
goes on. Where it is lost for good, this one takes its place: see [the next part](#when-the-disk-of-a-node-is-lost). Until
somebody types that the node waits, and the two others go on as long as both of them run.

Where a disk is lost while the cluster is being founded, `init` can ask for `--give-up` and a number. [SHARD.md](SHARD.md) §2
says what to look at before anybody types that. A wrong word there can cost the data of a cluster.

**A directory that comes from a copy** is not empty, so the node runs with it. That is not safe. The copy does not know
what the node has acknowledged since, and writes that were done can be lost
([#460](https://github.com/pchrysostomou/ananke/issues/460)). Nothing stops such a node yet. If the node has started
since the copy was made, the others find it out, and each says once, as a warning: "node 3 at ADDRESS runs on an older
copy of its disk". Stop that node then. At a new address the others do not look for it. And do not start it again and
again: once the copy has had more starts than the others know of, they believe it. Put the right disk back then, and it
is that one which they name as the older copy, at its next start.

## When the disk of a node is lost

Here node 3 has lost its disk, and nodes 1 and 2 run. Both have to run: with one of them alone the cluster stands still.

1. Keep the old disk, if there is one, and mount an empty one at `data`. Where the disk itself is sound and only what is on
   it is not, move the data directory to another place and make a new one by hand.
2. Start the node with its own file. If its machine has another address now, that address stands in its file. It waits.
3. Type at its machine: `ananke-server replace 3 --config FILE`.

The command says how far the node is. It can be stopped and typed again at any time, and the node goes on without it.

| It says | That means |
|---|---|
| asks nodes 1 and 2, and listens for ten seconds | nothing is written yet, and the old disk can still be put back |
| node 1 has heard the old node 3 less than ten seconds ago | if that one still runs, stop it. The new one goes on once nobody has heard it for ten seconds |
| waits for an answer of node 2 | see that node 2 runs. Before both have answered nothing is written |
| from here on the old disk of node 3 is worthless | the new store has its number. Do not put the old disk back any more |
| has its place with a new store | nodes 1 and 2 have it on their lists, and fill it |
| waits for its word in 41 ranges | in so many ranges the node does not vote yet, or has nothing yet |
| is settled: another disk may be replaced now | the node is whole, and the command ends with 0 |
| is settled, and does not know how the others are | the command has changed nothing. It ends with 0 as well, and that is no word for another disk |
| nodes 1 and 2 belong to no cluster | both have no data. Their disks may not be mounted: stop both nodes and look there. The command ends with 1 |

It ends with 1 where waiting is of no use, and says why. With 3 it has heard nothing new for a minute, and the node goes on.

**When a second disk may be replaced.** Once `replace 3`, typed at the machine of node 3, has ended with 0, and not before. A
0 that another node says of itself is not enough: one that has lost nothing is settled, and does not know how node 3 is. Until
node 3 is settled `replace 2` waits by itself. If the disk of node 2 can still be read, put it back: with it node 3 is filled,
and then node 2 can have its new disk. `--disk-is-gone` goes on beside a node that is not settled. Ranges in which that one is
not settled stand still for good then, and only a backup brings them back. So it is for a disk that nobody can read any more,
and for nothing else. Where there are such ranges the command does not come to its 0. It ends with 3 and names that price once
more.

**What not to do.** Do not start the old disk of node 3 again, in no node and under no number. Alone it does no harm: nodes 1
and 2 take nothing of it, and it ends with 16. But beside an older copy of the disk of node 1 or 2, which does not know that
it was replaced, it would be a majority, and the two would go on without what was written since
([#460](https://github.com/pchrysostomou/ananke/issues/460)). Nothing stops that yet. So it stays out of every node from then
on. And do not type `init` for a node whose cluster is there: it refuses, and names `replace`. Where none of the three disks
is mounted it cannot refuse, and founds a second cluster.

## When a node gets another address

Stop the node. In its own file change its line in `[cluster.nodes]`, and `listen` if it is there, and start it again. It finds the
others by its file or by its `NODE` and tells them where it is, once a second until each has the new address in its own
`NODE`. They need no change for that. Change its line in their files too, and start each of them again when it suits. A
client's `--nodes` needs the new address as well.

If all three get another address, change them one after the other, or change all three files first. Two nodes that moved
do not find each other if each knows only the old address of the other, from its file and its `NODE`: the third one does
not pass addresses on. Set the addresses in their files right and start them again.

A line "node 3 was thought to be at ADDRESS, and node 2 answers there" says that a file or a `NODE` has an old or a
wrong address of node 3. It comes at each start until node 3 is heard. If node 3 runs and it comes again, set the file
right.

## When the lists of two nodes differ

Each `NODE` lists the stores of the three nodes, and how many stores each of them has had. That is 1 for each from the
founding on, and no command gives a node a second store yet
([#459](https://github.com/pchrysostomou/ananke/issues/459)). Two nodes hear each other only with the same list. Where
two lists differ, the log says so, most of it only with `log = "debug"`:

- **A node waits for a list.** The others drop what it sends. Their log has `NodeDrops` with `another-list` for it, once
  a minute. The node asks them for their list. All that it needs is that they reach each other.
- **It takes a newer one.** Its log has `NodeWritten` with the new `counts`. From then on it goes by that list, and
  those that have the same one hear it.
- **An old store comes back,** after its node got a new one. Whoever has the newer list drops what it sends, as above.
  It asks them, hears that another store has its number, and ends with the exit code 16 (below). So does each later
  start. Nothing of it is written on its own disk, so a start that reaches neither of the two others runs on, alone and
  without a majority. It also runs on where both others have got a new store since: it takes the word of a store on its
  own list alone, and none of these is left. The warning is all that tells of it then, so stop it.

## When a node does not start

The last line says why, and the exit code says it too: the sample file lists them all. After the six codes here a new start
changes nothing until a person has done something. None of them is a reason to empty a directory or to delete one. A
service that starts the node again by itself can leave these out, in systemd by
`RestartPreventExitStatus=11 14 15 16 17 18`.

- **11, the directory is not there.** Mostly its disk is not mounted. The node never makes the directory itself, or it would
  wait on the empty place below the mount. This code also comes where a disk was mounted or taken away while the node waited:
  with the node's own disk in its place a new start is enough.
- **14, the file has another `[cluster]`** than the one with which this cluster was founded: other numbers, or another first
  range. Put the file right. Another address alone is no other cluster.
- **15, the directory is not this node's,** or not whole. Mostly `id` or `data` in the file is wrong. A directory without the
  file `NODE` comes from a version before this one, and no way leads from there to here. Where the disk itself is lost, the
  node gets [a new one](#when-the-disk-of-a-node-is-lost), and the last line names the command.
- **16, another disk has taken the place of this one.** The cluster needs nothing of this disk any more. Do not start it
  again. A service that does so all the same moves nothing at the others: each start asks them and ends.
- **17, a later version has written the directory.** Start that version.
- **18, an order has begun here that this version cannot finish,** an `add`. Start the version that has begun it. This one
  makes and sends nothing.
