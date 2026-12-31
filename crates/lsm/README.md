# Strata LSM-tree

[Architecture](../../docs/architecture.md) · [Garbage collection](../../docs/lsm_gc.md)

The store uses this engine twice. The main tree stores versions and lifetimes by blob
key. The relocation tree maps a moved version to its latest physical address. The
[`lsm` crate](src/lib.rs) handles byte ordering, memtables, sorted string tables (SSTs),
snapshots and compaction. The store supplies merge rules, partitioning and durable publication.

## Writes and flushes

The store assigns log sequence numbers (LSNs) and owns the foreground write-ahead
log (WAL). A put names the record already appended to a segment. A lifetime update
can change the same key without appending payload bytes. GC writes new relocations
directly into durable patch tables using a separate sequence.

The [memtable](src/memtable.rs) keeps each key's first version inline in its map entry.
Only keys with multiple versions need a history vector. Shared blocks hold the key
and value bytes. Once a generation freezes, the writer can switch to a fresh generation
while a worker flushes the old one. The retired generation's allocations can be reused.

Each entry records where the key prefix ends. Plain and prefixed entries can share a
generation and flush to the same patch table. The [engine](src/engine.rs) keeps a frozen
generation readable until it has installed the published manifest for the new SST.

## Recovery and reads

`Lsm::from_parts` opens the table directory with a manifest and the keyed mutations
the caller recovered. LSNs can have gaps. For instance, an epoch change consumes a
foreground LSN without producing a row in the blob tree.

`Lsm::materialize_through` stops before the first unflushed keyed mutation. If LSN 17 is
still in a memtable, a request to advance to 20 can reach at most 16.

`Lsm::get` captures a table snapshot and the active and frozen generations together.
The merge operator sees an optional base value and visible patches ordered by LSN.

## Ordering and merging

Keys use unsigned lexicographic byte ordering. Domain encodings must preserve the
intended order. For example, ordered integers use big-endian bytes. Conflicting patches
with the same key and LSN indicate corruption.

The [merge operator](src/merge.rs) returns new base bytes or `None` to remove a key.
A partial merge must preserve the effects of the selected patches on an unseen base.
The operator may emit garbage records. Reads discard them and compaction passes them
to the publisher. The reducer must be deterministic and perform no I/O.

## Manifest and publication

`Manifest` is the materialized live file set. Each partition contains non-overlapping base SST
metadata and possibly overlapping patch SST metadata. `TableMeta` describes exactly one SST file;
the RocksDB manifest row is the durable source for the materialized file set.

Compaction produces a small `ManifestEdit` containing removed paths and added base/patch SST
metadata. `Manifest::apply` validates and applies the entire edit atomically in memory. Disjoint edits
can apply in either order; there is no whole-manifest generation precondition.

`TableStore::reserve_for_compaction` atomically reserves all requested input SSTs or none of them.
Reservations exclude only other compactions: snapshots may continue to read the same files. Both
reservations and snapshots pin files against physical deletion and release their pins on drop. A
base-producing job must reserve every base SST whose range its output replaces.

`index` stores one materialized manifest per LSM in RocksDB. Compaction publication appends a
`ManifestEdit` through the manifest column family's merge operator. Edits for several LSMs can share
one RocksDB batch with segment and frontier changes, so the complete publication receives one atomic
database sequence number. Expensive table construction remains outside RocksDB; only metadata enters
its write path.

`Snapshot` captures an `Arc<Manifest>` and a maximum visible LSN. It pins every SST referenced
by that manifest, so compaction may publish replacement files immediately while cleanup retains the
old files for existing snapshots. `TableStore::remove_if_unpinned` bases physical deletion only on
file liveness, never on LSN bounds.

Point reads binary-search the non-overlapping base files, probe only overlapping patch files, filter
patches above the snapshot LSN, sort them by LSN, and invoke the merge operator. The caller still
chooses the partition and must capture the manifest and LSN as one
coherent view.

Two LSMs may share a patch file only when table format, partition count, key encoding, patch encoding,
and partition function match. One persisted `patch_format_id` names that complete compatibility
contract instead of modeling each component separately.

## SST format

An SST contains a small header, sorted checksummed data blocks, independently checksummed index and
Bloom blocks, and a checksummed footer with a fixed-size trailer. The format uses soft 64 KiB target
blocks, SHA-256 checksums, and XXH3 double-hashed Bloom probes. One key is never split across data
blocks.

Writers use a temporary file and sync-file, rename, sync-directory publication. Readers keep only the
footer's sparse index and Bloom filter in memory and use positioned reads for candidate blocks.

Each data block is either plain or prefixed, and one SST may contain both. A prefixed block contains
one `(key prefix, value prefix)` pair and stores only row suffixes. A pair may recur when prefixes
alternate or a block reaches its target size. The full-key sparse index covers every block. A
secondary index sorted by `(value prefix, key prefix, first full key)` supports scans of every key
pointing to one value prefix as well as exact-pair scans. Per-prefix-block suffix Bloom filters
reject missing suffixes. All encodings are explicit and do not use BCS.

## Garbage records and publication

The store's merge operator emits garbage records as it reduces versions. `Retired` and
`Expired` identify dead ranges. `SetLifecycle` updates an expiry hint. Each record names
a physical reference so that retiring one version cannot retire a later write to the same key.

[`GarbageLog`](src/garbage_log.rs) stores records in checksummed frames.
A large compaction can publish multiple frames. The store streams them into the global
log and syncs the log before the [metadata index](../index/src/publication.rs) commits
the manifest edit and final log position in one RocksDB batch.

Recovery verifies the committed position, truncates unpublished data and removes
orphaned rollover files. The [sweeper](../../docs/parallel-sweep-and-gc-activation.md)
groups committed records into segment-local logs. A separate durable publication
advances their offsets, segment summaries and the sweep cursor together.
