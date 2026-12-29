# Stores that the releases wrote

Each folder is a store of `ananke-storage` alone, written on a real disk by the code of the release that it is named
after, and by nothing else. `tests/releases.rs` opens each of them with the code of today, reads all of it and writes on.

Never write one again with a later tree, and never change its bytes: a store that a later build made says nothing of what
the release wrote.

## How they were made

`examples/release_store.rs` is the program. It uses only what 0.2.0 has already. For a release before this file it was
copied into the tag's tree and run there, with the tag's `Cargo.lock` and Rust 1.98.1. From the root of the repository,
with `<scratch>` any scratch directory:

```
git worktree add --detach <scratch>/v020 v0.2.0
cp crates/ananke-storage/examples/release_store.rs <scratch>/v020/crates/ananke-storage/examples/
(cd <scratch>/v020 && CARGO_TARGET_DIR=<scratch>/target-v020 \
   cargo run --release -p ananke-storage --example release_store -- <scratch>/v0.2.0-store)
cp -R <scratch>/v0.2.0-store crates/ananke-storage/tests/fixtures/
git worktree remove --force <scratch>/v020
```

The program was run 26 times with each of the two releases, and all runs of a release gave the same bytes. The store of
0.4.0 was written the same way, 26 times over, by the build of the commit that set the version.

**At a release**, run it on the release's commit (its first lines say how), and add the folder here and its line in
`tests/releases.rs`. That test is red from the change of the version on until the new release has its store.

## What they hold

A table with four keys, and a log. The first record of the log is the batch that the table was made of, so an open skips
it. The other three are in the log alone: a batch that replaces one of the four keys and deletes one, a put of a fifth
key, and a delete.

| Key | Value |
|---|---|
| `deleted` | none |
| `deleted in a batch` | none |
| `in the log` | `written later` |
| `in the table` | `written first, into the table` |
| `replaced` | `written later` |

0.2.0 and 0.3.0 differ in one file, the log: a record of 0.3.0 has four bytes more, the checksum of its header (D-027).
The store of 0.4.0 has the very bytes of 0.3.0's.

## Files

| SHA-256 | Bytes | File |
|---|---:|---|
| `5d699fbc8ec15f0c3d5f3339885f2486f9c7873a8d82bf3379b635f6c1206bd7` | 334 | `v0.2.0-store/000001.sst` |
| `b50e26f5a2f8bdd7040be43ba5249728b768610113082435f31d497df97da4d1` | 364 | `v0.2.0-store/000001.wal` |
| `b61e294a287ae059e5e4125c542baf3de26998d670ef8341237cde3eaf0269c2` | 25 | `v0.2.0-store/CURRENT` |
| `a7f9876bab5715f08e6217b948aba459b3079ed444e06fe214dd64603bda0420` | 44 | `v0.2.0-store/MANIFEST-000001` |
| `8a66fa87f3c50ee70e84e1df7f303262062afea5d54f7848aafbe77f74efe10c` | 104 | `v0.2.0-store/MANIFEST-000002` |
| `5d699fbc8ec15f0c3d5f3339885f2486f9c7873a8d82bf3379b635f6c1206bd7` | 334 | `v0.3.0-store/000001.sst` |
| `901de0a1cc68d07a98b4e4685f685617f804af114692c1c751c6edd0d812b9a4` | 380 | `v0.3.0-store/000001.wal` |
| `b61e294a287ae059e5e4125c542baf3de26998d670ef8341237cde3eaf0269c2` | 25 | `v0.3.0-store/CURRENT` |
| `a7f9876bab5715f08e6217b948aba459b3079ed444e06fe214dd64603bda0420` | 44 | `v0.3.0-store/MANIFEST-000001` |
| `8a66fa87f3c50ee70e84e1df7f303262062afea5d54f7848aafbe77f74efe10c` | 104 | `v0.3.0-store/MANIFEST-000002` |
| `5d699fbc8ec15f0c3d5f3339885f2486f9c7873a8d82bf3379b635f6c1206bd7` | 334 | `v0.4.0-store/000001.sst` |
| `901de0a1cc68d07a98b4e4685f685617f804af114692c1c751c6edd0d812b9a4` | 380 | `v0.4.0-store/000001.wal` |
| `b61e294a287ae059e5e4125c542baf3de26998d670ef8341237cde3eaf0269c2` | 25 | `v0.4.0-store/CURRENT` |
| `a7f9876bab5715f08e6217b948aba459b3079ed444e06fe214dd64603bda0420` | 44 | `v0.4.0-store/MANIFEST-000001` |
| `8a66fa87f3c50ee70e84e1df7f303262062afea5d54f7848aafbe77f74efe10c` | 104 | `v0.4.0-store/MANIFEST-000002` |
