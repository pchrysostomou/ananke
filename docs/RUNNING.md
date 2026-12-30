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
client() { ../target/release/ananke-client --nodes 1=127.0.0.1:7101,2=127.0.0.1:7102,3=127.0.0.1:7103 "$@"; }
client put greeting hello
client get greeting
```

Range 2 has all your keys. A node logs when it begins to lead a range, so the last such line names the leader. Kill it: the
other two choose another one, and the client waits for that.

```sh
leader=$(grep -h "RaftLeader.* range: 2," node-*.log | sort | tail -1 | sed "s/.*server: \([0-9]*\),.*/\1/")
kill -9 $(cat node-$leader.pid)
client get greeting
client put greeting "hello again"
```

Start it again, and it catches up. If it was away for longer than the logs of the others reach, it gets a copy of each such
range, and the node that makes the copy applies nothing meanwhile (`snapshot_threshold` in the sample file). If its log shows
`RaftSnapshot {` for the same range again and again, that range is written faster than a copy arrives: raise
`snapshot_threshold` and `log_mib` on all nodes, for any of them may lead next, or slow the writes. It goes on until they
slow down. A node that ends by itself says why in its last line, and its exit code says it too.

```sh
../target/release/ananke-server node --config node-$leader.toml 2>> node-$leader.log & echo $! > node-$leader.pid
client get greeting
kill $(cat node-*.pid)
```

`client --help` lists the client's exit codes. After 4, *unknown*, a write may have happened or may still happen: read the key
before you write again. To begin anew, delete the directory `three-nodes`.

## When the log has `RaftReadsFull`

A leader answers a read once a second node has confirmed that it still leads. In that range 4,096 reads wait for this, so the
node refuses each further one and tells its client to ask again. The log has this line once, as it begins. A later line, `has
refused no read of range`, says how many they were. The node is in order and has lost nothing. Mostly one node of the three
was filled again after a loss (its log has `RaftRefused` at the start that found the loss, and `RaftReseeded` at each start
since). Such a node confirms no read any more. If the other one is away or slow then, bring that one back. It can also be that
this node is far behind with what it has to apply.

## When a node ends with exit code 21

**21: the disk gave an error.** The last line has the system's reason, and at most places of a start also what the node was doing.
It names no file. The node has given nothing up: its store is as it was, and the next start opens it. Put the cause right, and
start the node again. Mostly it is one of these: a file of the store that this user may not read, a limit of open files that is
too low (`ulimit -n`), or a disk that has gone read-only while the node ran.

**One case is different.** Where the log has the warning `RaftRefused` since the node's last start, something in the store was
lost, and the node has given it up. The warning says why. Put the cause right and start the node again: the others fill it, so
keep them running.

**If several nodes end so at the same time,** look for one cause that they share. Nothing is lost by that, unless a log has
`RaftRefused`. Do not empty a directory and do not start a node on a new one: put the cause right first.

**If it is the same each time and the disk itself is broken,** this copy of the data does not come back by a start. As long
as the other nodes are a majority they go on without this one. Keep the disk as it is. *Never start the node on an empty
directory under its old number:* it would take itself for new and could vote as if it had never seen anything, and writes that
were done can be lost ([#43](https://github.com/pchrysostomou/ananke/issues/43)).
