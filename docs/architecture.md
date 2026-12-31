# How Strata stores a blob

Strata writes payloads in arrival order. Later, the collector can group records that
expire together, even if they arrived hours apart. It can make this decision independently
of which key range the index is compacting.

[Store guide](README.md) · [Garbage collection](lsm_gc.md) · [Paper, §§4–7 (PDF)](strata.pdf)

## What lives on disk

| Structure | What it answers | Implementation |
| --- | --- | --- |
| Ingest and retention segments | Where are the payload bytes? | [Record format and I/O](../crates/segment/src/lib.rs) |
| Main LSM-tree | Which versions of this key are visible, and where were they last seen? | [Blob state and merge rules](../crates/store/src/blob_lsm/mod.rs) |
| Relocation LSM-tree | Where did the collector move this version? | [Relocation store](../crates/store/src/relocation/store.rs) |
| RocksDB metadata | Which files, manifests, shard generations and checkpoints are committed? | [Metadata index](../crates/index/src/lib.rs) |
| Store write-ahead log | Which foreground mutations must recovery replay? | [WAL](../crates/store/src/wal.rs) |
| Global and segment-local garbage logs | Which byte ranges are dead, and which have known lifetimes? | [Garbage records](../crates/lsm/src/garbage_log.rs) |

Both trees use the same [LSM implementation](../crates/lsm/README.md). It stores recent
updates as patches and folds them into sorted base files. Both trees partition on the
blob key, so compaction can join matching ranges without searching the whole relocation tree.

## A record moves twice

Suppose shard 7 receives a blob named `photo`. Its first write has payload LSN 42.
The key, shard generation and payload LSN identify that version wherever its bytes move.
For clarity the table shows just the segment part of each physical address.

| Event | Main index | Latest relocation for version 42 | Read path |
| --- | --- | --- | --- |
| Write | S1 | — | Read S1 |
| Collector moves it to S8 and retires S1 | S1 | S8 | Resolve version 42 to S8 |
| Collector moves it again and retires S8 | S1 | S12 | Resolve version 42 directly to S12 |
| Full compaction repairs the pointer | S12 | No longer needed for this pointer | Read S12 |

A [reader](../crates/store/src/read.rs) first checks whether the version is still visible.
If its segment is readable, it uses that copy directly. If the segment was deleted,
the reader checks a relocation cache and then, on a miss, makes one logical lookup in
the relocation tree. That lookup may read multiple index blocks.

An overwrite gets a new payload LSN. A dropped and recreated shard gets a new generation.
Either change prevents a read from following the old version's relocation.

## When to move bytes

![A, C and D move to a file for epoch 40. B moves to another for epoch 50 and stays there when the first file expires.](assets/placement.svg)

Consider four 100 MiB records in one shard. With a mixed file, freeing 300 MiB at epoch 40
would require copying the 100 MiB survivor. If the collector already grouped the records
during an earlier rewrite, the segment for epoch 40 can be unlinked once it is safe.
A lifetime extension can keep part of that segment alive.

The [planner](../crates/gc/src/planner.rs) weighs space it could reclaim now against
future expiries. It can sort a live ingest segment into per-shard files for individual
epochs. Small groups and unknown lifetimes can share a spillover file. With unpredictable
deletions, the collector uses the dead fraction and reclaimable bytes to choose a rewrite.
[How the collector learns about dead bytes](lsm_gc.md) explains why a deletion and a
drop in disk usage can occur at different times.

## What survives a crash

The [writer](../crates/store/src/writer/commit.rs) appends payload bytes and a store WAL
entry before applying the keyed mutation. A sync makes the required files durable and
publishes a checkpoint with the durable LSN. That boundary is the application's guarantee.

[Recovery](../crates/store/src/recovery.rs) checks segment data and the WAL together.
With the default point-in-time policy, it can retain a complete tail or roll an incomplete
unpublished tail back to the checkpoint. An acknowledged, unsynced write can therefore
survive a restart, but callers cannot rely on it.

GC has a separate publication path. It persists the copied bytes and a relocation table
before atomically activating the new locations in RocksDB. It can then retire the source
once readers and outstanding accounting work allow it. GC moves consume no foreground
write LSNs.
