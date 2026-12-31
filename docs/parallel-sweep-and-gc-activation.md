# Parallel sweeping and GC activation

[Garbage collection](lsm_gc.md) · [Sweeper](../crates/index/src/sweeper.rs) · [Forwarding routes](../crates/index/src/garbage_forwarding.rs)

A collector can finish copying a segment while some retirements for that segment are
still waiting in the global log. Draining the entire backlog under the publication lock
would block later compactions. Strata processes bounded batches and records where to
send outstanding events when a move becomes visible.

## Bounded map and reduce

The coordinator stops after 256 frames, 1,048,576 records or 64 MiB of encoded data,
whichever limit it reaches first. The final frame can cross a size limit because the
reader always takes a complete frame. Up to four workers read, checksum and decode independent
frames. The coordinator restores frame order, follows any GC forwarding routes, and groups records by destination segment.

Up to four reducers process segment logs concurrently. Each segment has one writer per batch.
Reducers reuse validated writers and folded overlays, apply events in order,
and append once per segment. The existing filesystem sync precedes a single RocksDB commit of
all segment positions, summary deltas, forwarding-route removals and the global cursor. No
worker independently commits a cursor. All workers join on failure; successful partial appends
remain unpublished and normal recovery truncates them on retry. Cached writers are retained only
after successful publication. Completed reducer overlays are capped at 1 GiB combined, in
addition to the existing 1 GiB cache and the overlays currently being processed by workers.

The publication mutex still serializes each bounded sweep with GC activation and compaction
publication. It is released between batches. The sweeper wakes GC and checks shutdown after
bounded groups even if the producer keeps the log nonempty.

## Activation with incomplete garbage knowledge

GC copies and rechecks records using the source overlays already available. It may conservatively
activate bytes that a pending event will later identify as garbage. Logical blob reads still
resolve the blob's current version first; publishing a physical relocation does not resurrect a
logical deletion.

Under the publication mutex, activation captures the committed global head H. In the **same
synced batch** as the relocation manifest and output/source states, it stores a route for each
source segment: its copied `(offset, length)` ranges, destination references, and boundary H.

When sweeping an event from a frame ending at or before H, apply it to the old segment and
forward it to each matching new copy. Chained moves are followed in order. Events after H are
not forwarded through that route: notably, GC's own source-retirement frame comes after H and
must never retire the new copy. Compactions publishing after activation retain their existing
in-flight activation routing.

Routes persist across restart. They are removed atomically with a sweep cursor at or beyond H.
The source-retirement frame ensures every route is encountered again even when no older event
names that source. Routes are independent of the relocation LSM's later reference healing.
Monotonically increasing destination segment IDs reject cycles and malformed moves.

Physical source retirement uses `u64::MAX` as its garbage-log sort LSN. It allocates no foreground
LSN and sorts after logical history. Reusing the latest foreground LSN could collide with a
pending lifecycle/expiry event at the same logical position when the source log is rebuilt.
The route boundary is a **log position**, not this sort LSN.

Output lifetimes are seeded only from already swept source knowledge. Reading a newer blob-LSM
lifetime at activation would allow an older pending hint to overwrite it later. Unknown lifetimes
remain conservative. The first relocation-healing compaction supplies the current lifetime even
when that lifetime predates activation; subsequent passes over already-healed refs do not repeat
that hint.

## Remaining constraints

This removes global catch-up from **activation**. Safe physical deletion still requires a durable
relocation, released snapshots, and evidence that the source is empty. Clock-based expiry keeps
its conservative accounting frontier. Neither deletion nor expiry is allowed to guess that an
unswept lifetime extension does not exist.

The `garbage_forwarding` column family holds pending routes. Existing stores create it on open;
no payload or SST rewrite is needed. Do not downgrade to a writer that ignores these routes while
any remain outstanding. Routes are temporary metadata proportional to copied records with
outstanding sweep work. Activation can retain extra obsolete copies while sweeping lags; this is
a space tradeoff, not a promise that all GC reclamation is independent of sweeping.

## Validation

Regression tests cover parallel event order, rolled files, batch limits, corrupt frames, failed
local appends and retry, forwarding through two moves after restart, preventing GC source
retirement from reaching the destination, and actual GC activation with an unchanged lagging
sweep cursor. A store test checks that a pending expiry at the durable foreground LSN cannot
collide with GC's source-retirement marker.

Run the [sweeper regression tests](../crates/index/tests/garbage_log_sweeper.rs) from
the repository root. The optional throughput benchmark compares one and four workers.

```sh
cargo test --locked -p index --test garbage_log_sweeper
cargo test --locked -p index --lib sweep_reducer_throughput -- --ignored --nocapture
```
