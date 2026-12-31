# ![Strata — embedded blob storage for Rust](docs/assets/strata.svg)

**[Read the paper (PDF)](docs/strata.pdf)** · [Quickstart](#quickstart) · [Using Strata](docs/README.md) · [Architecture](docs/architecture.md) · [Benchmarks](docs/benchmarks.md)

**Three blobs expire today. Why rewrite the fourth?**

Strata is an embedded Rust blob store for data with different lifetimes. It appends blobs
in arrival order and groups them by expiry during garbage collection. When the first group
expires, Strata can delete its file and leave the longer-lived blob untouched.

![Four records arrive in one file. A, C and D expire at epoch 40. Moving B into a separate file for epoch 50 lets Strata reclaim 300 MiB without moving B again.](docs/assets/placement.svg)

**What if you don't know when a blob will expire?** Use ordinary deletes. Strata tracks
dead bytes in each file and waits until a rewrite can reclaim enough space. In the
[paper’s random-delete experiment](docs/benchmarks.md#results-from-the-paper),
Strata wrote **51% fewer bytes to the device** than RocksDB BlobDB at roughly **1.19×**
space amplification for both engines. The test used 16 KiB values, a target of 12,800
puts/s and up to four BlobDB subcompactions.

## Quickstart

Install [Rust and the native build tools](docs/README.md#build-prerequisites), then run the example from the repository root.

```sh
cargo run --locked --example quickstart
```

The [example](examples/quickstart.rs) uses a temporary directory. It syncs a blob,
reopens the store, then advances the application’s clock by one epoch.

```text
Epoch 0: photo survived a restart
Epoch 1: photo has expired
```

The application sets the lifetime and writes the payload in one batch.

```rust
let expiry = store.current_epoch()? + 1;
let mut batch = store.batch();
batch.set_blob_lifetime(key.clone(), expiry);
batch.put(shard, key.clone(), &b"hello"[..]);
batch.write()?;
store.sync()?;
```

A successful write is visible to readers. Use `sync()` when you need it to survive a crash.
[Open a persistent store](docs/README.md#open-a-store) or [explore the API](crates/store/src/store.rs).

## How a read survives a move

The main index maps a key and shard to a location in a segment. Garbage collection can
move the payload without updating that index on the foreground write path.

- **On a move**, the collector publishes the new location in a second on-disk LSM-tree.
- **On a read**, if the old segment is gone, one logical lookup finds the latest location
  for that version, even after multiple moves.
- **During compaction**, Strata repairs stale pointers and reports obsolete versions
  to the collector.

The tradeoff is a second index and extra work on stale reads.
[Follow a record through two moves](docs/architecture.md#a-record-moves-twice).

## Explore the repository

| If you want to… | Start here |
| --- | --- |
| Embed Strata in Rust | [Store guide](docs/README.md) · [Runnable example](examples/quickstart.rs) |
| Understand placement and recovery | [Architecture](docs/architecture.md) · [Garbage collection](docs/lsm_gc.md) |
| Compare Strata with BlobDB | [Benchmark guide](docs/benchmarks.md) · [Lifecycle harness](crates/realistic-bench/README.md) |
| Build and test a change | [Workspace guide](docs/README.md#development) |

**License** &nbsp; Apache-2.0
