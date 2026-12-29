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

Start it again, and it catches up. A node that ends by itself says why in its last line, and its exit code says it too.

```sh
../target/release/ananke-server node --config node-$leader.toml 2>> node-$leader.log & echo $! > node-$leader.pid
client get greeting
kill $(cat node-*.pid)
```

`client --help` lists the client's exit codes. After 4, *unknown*, a write may have happened or may still happen: read the key
before you write again. To begin anew, delete the directory `three-nodes`.
