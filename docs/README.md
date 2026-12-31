# Using Strata

Strata is an embedded Rust library for storing blobs on local disk. The host application
chooses the shard, supplies the key and advances a logical clock. Strata manages the
files, indexes, crash recovery and background collection.

[Quickstart](../examples/quickstart.rs) · [Architecture](architecture.md) · [Garbage collection](lsm_gc.md) · [Benchmarks](benchmarks.md) · [Paper (PDF)](strata.pdf)

## Build prerequisites

The [toolchain file](../rust-toolchain.toml) selects Rust 1.93. Install Rust through
[rustup](https://rustup.rs/) and a C++ toolchain with Clang and libclang. The first build
compiles RocksDB for store metadata and can take several minutes.

On macOS, install the Xcode command line tools with `xcode-select --install`.
On Ubuntu, install `build-essential`, `clang`, `libclang-dev`, `cmake` and `pkg-config`.

Run commands from the repository root. The main workspace builds independently of Walrus.

```sh
cargo run --locked --example quickstart
cargo doc --locked --workspace --no-deps --open
```

## Open a store

Depend on the top-level `strata` crate. For a Rust project next to the Strata checkout, add
the following dependency to the application's `Cargo.toml`.

```toml
[dependencies]
strata = { path = "../strata" }
```

This program stores a photo in shard 7. Run it twice from the same directory to reopen
the same namespace. Calling `add_shard` on an active shard returns its current generation.

```rust
use strata::{BlobKey, StrataStore, StrataStoreConfig};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = StrataStoreConfig::new("./data", "photos");
    let store = StrataStore::open(config, Default::default())?;
    let shard = store.add_shard(7)?;
    let key = BlobKey::new(b"sunset".to_vec())?;

    let lsn = store.put(shard.id, &key, b"image bytes")?;
    store.sync()?;
    assert!(store.published_lsn()? >= lsn);

    let value = store.get_from_shard(shard.id, &key)?;
    assert_eq!(value.as_deref(), Some(&b"image bytes"[..]));
    Ok(())
}
```

Keep the namespace and `lsm_partition_count` stable across restarts. Both indexes use the
same partition count on disk. The store rejects a different count when it reopens.

## Visibility, durability and expiry

A log sequence number (LSN) orders each foreground mutation. A successful `put` makes
its value visible. To acknowledge a durable write, call `sync()` or wait until
`published_lsn()` reaches the returned LSN. A single sync can cover many writes.
The store API blocks the calling thread.

| Operation | Scope and effect |
| --- | --- |
| `get_from_shard(id, &key)` | Read one active shard. The convenience method `get(&key)` reads the standalone shard. |
| `set_blob_lifetime(&key, end)` | Set a future end epoch shared by all shards of the key. |
| `increment_epoch()` | Advance the application clock by one. Reads hide blobs whose end epoch has arrived. |
| `tombstone(id, &key)` | Remove the version in one shard. Other shards remain readable. |
| `delete_key(&key)` | Remove all shard versions and clear the key's lifetime. A later put starts fresh. |
| `drop_shard(id)` | Fence that generation and schedule cleanup. Re-adding the shard creates a new generation. |

Keys are nonempty byte strings of at most 4 KiB. An epoch is an integer supplied by the
application. Elapsed wall time never advances it. A key without a lifetime stays live until
an overwrite, deletion or shard drop retires its version.

When a deadline is known on arrival, submit the lifetime and payload in the same
[batch](../crates/store/src/batch.rs) as in the [quickstart](../examples/quickstart.rs).
To extend a live blob, update its lifetime before expiry. Setting a new lifetime after
expiry applies to a future write and cannot restore expired bytes.

## Development

Run the core tests first. Enable all features to include the internal profiling paths.

```sh
cargo test --workspace --locked
cargo test --workspace --locked --all-features
```

Three standalone workspaces depend on the Walrus `typed-store` crate. Cargo resolves
their own lockfiles only when you select them. They share the root `target/` directory
through [Cargo configuration](../.cargo/config.toml).

| Workspace | When to run it |
| --- | --- |
| [port-compat](../crates/port-compat/tests/compat.rs) | Changing key encoding or how Strata embeds in a host RocksDB database |
| [bench](../crates/bench/src/main.rs) | Timing individual storage operations or [testing delete reclamation](delete_benchmark.md) |
| [realistic-bench](../crates/realistic-bench/README.md) | Comparing complete Strata and BlobDB workloads under concurrent traffic |

```sh
cargo test --locked --manifest-path crates/port-compat/Cargo.toml
cargo test --locked --manifest-path crates/bench/Cargo.toml
cargo test --locked --manifest-path crates/realistic-bench/Cargo.toml
```

The compatibility suite checks keys and database embedding. The [value format tests](../crates/index/tests/value_wire_format.rs)
cover Strata's MessagePack encoding separately.
