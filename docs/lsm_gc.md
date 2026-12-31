# From a logical delete to free space

A delete changes what readers see immediately. Space returns to the filesystem later.
The steps below follow a blob that shares its segment with other live records.

[Architecture](architecture.md) · [Sweeping and forwarding](parallel-sweep-and-gc-activation.md) · [Delete benchmark](delete_benchmark.md)

## 1. Discover the obsolete version

The writer records a tombstone in the store WAL and applies it to the main LSM-tree.
The [merge operator](../crates/store/src/blob_lsm/merge.rs) applies mutations in sequence
order. Reads can now return a miss even though the payload bytes are still on disk.

During compaction, the same merge rules identify obsolete versions. A full pass also
consults the relocation tree so that a retirement can name the right physical copy.
Overwrites, whole-key deletes, expired lifetimes and dropped shard generations can all
make versions unreachable.

## 2. Publish the evidence

Compaction stages garbage records in bounded frames. It syncs the new tables and log
before [publishing the manifest edit and committed log position](../crates/index/src/publication.rs)
in one RocksDB batch. A crash before that publication leaves no visible partial history.

The [sweeper](../crates/index/src/sweeper.rs) groups committed records by segment and
writes segment-local logs. Once those files are durable, a single batch advances the sweep
cursor and publishes the local offsets and summary changes. Each summary includes byte
counts and an expiry histogram. The local log identifies the exact ranges.

## 3. Choose a segment

The [planner](../crates/gc/src/planner.rs) uses summaries to rank possible actions.
For unpredictable deletes, a rewrite must clear both the garbage-fraction and reclaimable-byte
thresholds. For known lifetimes the planner can also sort a populated ingest file into
expiry groups. A segment whose contents are all reclaimable needs no copying.

The [copy worker](../crates/store/src/gc/copy.rs) scans the source in offset order and
skips ranges known to be dead. Unclassified records remain eligible for copying, so a
lagging sweep can cause extra work without making a live record disappear.

## 4. Publish the move and retire the source

The [publisher](../crates/store/src/gc/publish.rs) rechecks staged records against the
swept state and filters copies that became obsolete. It writes surviving locations to an
immutable relocation table. Activation commits the table and segment metadata together
with routes for [garbage still waiting to be swept](parallel-sweep-and-gc-activation.md).
This avoids a primary-index query for every record copied.

Once the relocation is durable, the source is empty and relevant readers have released
their snapshots, a separate deletion plan can remove the file. Compaction will repair
stale main-index references on a later pass.

## Why disk usage can lag

- A cold key can wait for compaction to discover an obsolete version.
- A sweep can lag behind published garbage. Check the committed head and the sweep cursor.
- A partly live file can stay below the rewrite threshold even after all client writes stop.
- An exact-epoch file can be removed as a whole once expiry is safe. A lifetime extension
  may keep records live beyond the original deadline.
- Dropping a shard fences the old generation. [Shard cleanup](../crates/store/src/shard_gc.rs)
  can remove its retention files together. Mixed ingest files still need per-record accounting.

## Older databases

The former projection engine used a separate accounting index and column families.
The current open path does not migrate stores written with those retired families.
Keep a compatible reader when working with a pre-migration database.
