# Strata realistic lifecycle benchmark

`realistic-bench` is a standalone, time-bounded comparison harness for Strata and RocksDB
BlobDB. It is intentionally separate from `bench`, whose cases isolate individual storage
operations.

For the workloads used in the [Strata paper](../../docs/strata.pdf), see the [benchmark guide](../../docs/benchmarks.md).

## Workloads

In the default retention mode, writers share a budget. The controller increases
concurrency when the read and delete targets are met and backs off when they slip.
Readers validate live and deleted keys against a client-side model. A sampler tracks
allocated blocks, apparent file sizes and free space throughout the run.

- **Retention.** Delete workers issue tombstones after `--retention`, measured from
  acknowledgment. Set `--retention-jitter-percent 50` to spread deletions uniformly
  from half to one and a half times that interval. The default has zero jitter.
- **Epoch.** Use `--lifetime-mode epoch` to assign a deterministic, uniformly random end
  epoch per key. The default epoch lasts five minutes. The offset ranges from
  `--min-future-epoch-offset` (1) through `--future-epochs` (52). Strata writes the
  lifetime and payload in the same batch. The harness advances the clock at each
  boundary. For BlobDB it keeps a queue in memory and issues point deletes at expiry.

The in-memory queue gives BlobDB a favorable baseline. The comparison excludes the
storage and writes a persistent expiry queue would require.

The workload stops at `--duration`. The harness takes a terminal space snapshot, then performs no
more client reads, writes, deletes, or explicit syncs during `--cleanup-grace`. Internal GC and
compaction stay alive, and a second space snapshot measures how much space the engine can recover
without new traffic.

## Fairness rules

Use the same workload flags for both engines and change only the root, metrics address, and
engine-specific configuration. Run on an empty, dedicated filesystem directory. The harness
refuses a non-empty `--root` so old files cannot contaminate the score.

BlobDB uses typed-store, has WAL enabled, and uses RocksDB's normal `sync=false` writes. The harness
does not invoke either engine's explicit `sync()` API by default; `--sync-interval 0` means only
that the harness-level sync loop is disabled and does not disable an engine's internal durability
work. Match the effective durability policy, not merely this flag. In particular, a Strata build
with a one-second internal durability interval is not durability-equivalent to BlobDB `sync=false`
with `--sync-interval 0`; give BlobDB an equivalent WAL-sync cadence or expose and align both
engines' internal policies before comparing throughput and tail latency.

`qualified=true` requires all of the following at the terminal cutoff:

- no storage or reference-model correctness errors;
- achieved read rate at or above `--read-attainment-percent` of the requested rate;
- overall read p99 at or below `--read-p99-slo`;
- at least `--delete-timely-percent` of completed or already-SLO-violating delete obligations
  acknowledged within `--delete-lag-slo`.

Compare accepted put bytes/second only among qualified runs. For similarly qualified runs, lower
terminal and post-grace allocated bytes wins the space part of the comparison. Filesystem free bytes
are reported as a sanity check, but directory allocated bytes are the comparable measure because
other processes can change filesystem-wide free space.

For epoch-lifetime runs, use a fixed `--put-ops-per-second` when comparing reclamation work. That
gives both engines the same deterministic key/lifetime prefix instead of letting different maximum
throughputs produce different datasets. A 52 × 5-minute future window takes 260 minutes to fill;
therefore a 300-minute run contains only about 40 minutes of steady-state expiry. Use a longer run
when steady-state behavior matters more than turnaround time. Cleanup grace intentionally stops the
epoch clock as well as client traffic, so it measures reclamation of epochs that expired during the
workload rather than expiring additional cohorts after load stops.

Match `--segment-max-bytes` and `--rocksdb-blob-file-size`, or deliberately run a size matrix. With
52 uniformly populated lifetimes, a 1 GiB Strata ingest segment contains about 20 MiB per epoch on
average, above the default 8 MiB exact-epoch routing threshold. A 256 MiB segment contains only
about 5 MiB per epoch and will legitimately route much more data to spillover, testing a different
policy rather than the intended exact-epoch case.

## Example runs

Build from the repository root. Set `BENCH_DIR` to a writable test directory on a volume
with enough space for both runs. The rate controller can write much more than a fixed-rate test.
For a small first run, use the [smoke test](../../docs/benchmarks.md#run-a-small-comparison).

```sh
cargo build --release --locked --manifest-path crates/realistic-bench/Cargo.toml
BENCH_DIR="$(mktemp -d)"
```

Run Strata first.

```sh
target/release/realistic-bench \
  --engine strata \
  --root "$BENCH_DIR/realistic-strata" \
  --duration 30m \
  --retention 5m \
  --cleanup-grace 10m \
  --payload-size 1MiB \
  --initial-write-workers 1 \
  --min-write-workers 1 \
  --max-write-workers 64 \
  --read-workers 8 \
  --read-ops-per-second 5000 \
  --read-deleted-percent 50 \
  --read-p99-slo 100ms \
  --read-attainment-percent 95 \
  --delete-workers 8 \
  --delete-lag-slo 30s \
  --delete-timely-percent 99 \
  --control-interval 5s \
  --sync-interval 0 \
  --strata-gc true \
  --metrics-listen 127.0.0.1:9184
```

Run BlobDB with the same client workload.

```sh
target/release/realistic-bench \
  --engine blobdb \
  --root "$BENCH_DIR/realistic-blobdb" \
  --duration 30m \
  --retention 5m \
  --cleanup-grace 10m \
  --payload-size 1MiB \
  --initial-write-workers 1 \
  --min-write-workers 1 \
  --max-write-workers 64 \
  --read-workers 8 \
  --read-ops-per-second 5000 \
  --read-deleted-percent 50 \
  --read-p99-slo 100ms \
  --read-attainment-percent 95 \
  --delete-workers 8 \
  --delete-lag-slo 30s \
  --delete-timely-percent 99 \
  --control-interval 5s \
  --sync-interval 0 \
  --rocksdb-write-buffer-size 512MiB \
  --rocksdb-db-write-buffer-size 1GiB \
  --rocksdb-max-write-buffer-number 2 \
  --rocksdb-high-pri-threads 4 \
  --rocksdb-low-pri-threads 1 \
  --rocksdb-blob-gc true \
  --metrics-listen 127.0.0.1:9184
```

Do not add `--rocksdb-max-background-flushes` unless that tuning is intentionally part of the
configuration under test. Supplying it sets RocksDB `max_background_jobs` to four times the value,
matching RocksDB's derived flush allocation.

## Epoch-lifetime comparison

Use the same command for both engines, changing only `--engine`, `--root`, the metrics port, and
engine-specific tuning. The example below uses the same build and `BENCH_DIR` as above.

```sh
target/release/realistic-bench \
  --engine strata \
  --root "$BENCH_DIR/lifetime-strata" \
  --lifetime-mode epoch \
  --epoch-duration 5m \
  --future-epochs 52 \
  --duration 300m \
  --cleanup-grace 10m \
  --payload-size 1MiB \
  --put-ops-per-second 1 \
  --initial-write-workers 1 \
  --min-write-workers 1 \
  --max-write-workers 64 \
  --read-ops-per-second 1000 \
  --delete-workers 8 \
  --delete-lag-slo 30s \
  --delete-timely-percent 99 \
  --sync-interval 0 \
  --segment-max-bytes 1GiB \
  --strata-gc true \
  --metrics-listen 127.0.0.1:9184
```

For BlobDB, use `--engine blobdb`, a fresh root, another metrics port, and the desired RocksDB
options. Set `--rocksdb-blob-file-size 1GiB` to match the Strata segment size in this example.
Its delete workers become the manual epoch-expiry service; the same workers are not started for
Strata in epoch mode. One 1 MiB put per second writes roughly 18 GiB over 300 minutes; size the rate
from the disk budget before starting a long run.

The scorecard and Prometheus output include native expiration count versus manual tombstone count,
actual lifetime assignments per future offset, Strata exact-epoch/spillover bytes and epoch-directory
count, Strata GC copied/deleted/reclaimed bytes, BlobDB relocated blob bytes, and terminal/post-grace
allocated space. These distinguish clean epoch placement from merely reaching a small final size by
rewriting large amounts of live data.

## Prometheus metrics

All client and filesystem metrics start with `strata_realistic_bench_` and carry an `engine` label.
The most important queries are:

```promql
# Accepted logical write MiB/s
rate(strata_realistic_bench_put_payload_bytes_total[$__rate_interval]) / 1024 / 1024

# Logical bytes retired by native expiry or tombstone acknowledgement, MiB/s
rate(strata_realistic_bench_retired_payload_bytes_total[$__rate_interval]) / 1024 / 1024

# Native Strata expirations versus BlobDB manual tombstones
rate(strata_realistic_bench_native_expirations_total[$__rate_interval])
rate(strata_realistic_bench_operation_successes_total{operation="delete"}[$__rate_interval])

# Strata epoch placement achieved on disk
strata_realistic_bench_strata_exact_epoch_bytes
strata_realistic_bench_strata_spillover_bytes
strata_realistic_bench_strata_epoch_directories

# Client operation rate
sum by (engine, operation) (
  rate(strata_realistic_bench_operation_successes_total[$__rate_interval])
)

# Client-visible p99 by operation
histogram_quantile(0.99,
  sum by (engine, operation, le) (
    rate(strata_realistic_bench_operation_duration_seconds_bucket[$__rate_interval])
  )
)

# Database space actually allocated on disk
strata_realistic_bench_directory_allocated_bytes

# Apparent bytes split into segment, Strata LSM table, RocksDB SST, and RocksDB blob files
strata_realistic_bench_storage_file_apparent_bytes

# Strata segment-file I/O MiB/s, including foreground and GC traffic
rate(strata_store_segment_file_bytes_read_total[$__rate_interval]) / 1024 / 1024
rate(strata_store_segment_file_bytes_written_total[$__rate_interval]) / 1024 / 1024

# Strata durability p99 by non-overlapping phase
histogram_quantile(0.99,
  sum by (phase, le) (
    rate(strata_store_sync_phase_duration_seconds_bucket[$__rate_interval])
  )
)

# Each durability phase's additive share of total sync wall time
sum by (phase) (
  rate(strata_store_sync_phase_duration_seconds_sum[$__rate_interval])
) / scalar(sum(rate(strata_store_sync_duration_seconds_sum[$__rate_interval])))

# Live bytes copied by each engine's GC
rate(strata_store_gc_output_bytes_total[$__rate_interval]) / 1024 / 1024
rate(strata_realistic_bench_blobdb_gc_bytes_relocated[$__rate_interval]) / 1024 / 1024

# Selected versus successfully completed plans by Strata GC strategy
sum by (strategy, action) (rate(strata_store_gc_strategy_selected_total[$__rate_interval]))
sum by (strategy, action) (rate(strata_store_gc_strategy_completed_total[$__rate_interval]))

# Actual net physical reclamation attributed to its originating Strata GC strategy
sum by (strategy) (rate(strata_store_gc_strategy_reclaimed_bytes_total[$__rate_interval]))

# Logical/physical space amplification
strata_realistic_bench_space_amplification_ratio
```

Strata exports direct net physical GC reclamation as
`strata_store_gc_reclaimed_bytes_total`. BlobDB does not expose an equivalent counter. Its net
physical reclaim rate can be derived from the blob-file counters exposed by this harness:

```promql
clamp_min(
  rate(strata_realistic_bench_blobdb_blob_file_bytes_written[$__rate_interval])
  - deriv(strata_realistic_bench_blobdb_total_blob_file_bytes[$__rate_interval])
  - rate(strata_realistic_bench_blobdb_gc_bytes_relocated[$__rate_interval]),
  0
)
```

The subtraction removes live bytes copied by GC; those bytes are write amplification, not net
reclamation. The directory allocated-byte graph remains the engine-neutral source of truth for the
terminal result.

Import [`grafana-dashboard.json`](grafana-dashboard.json) for a ready-made dashboard. Run one engine
per process; to display Strata and BlobDB simultaneously, scrape each process with the existing
`job="strata-bench"` and distinct Prometheus targets. The harness's unique metric prefix keeps it
separate from focused `strata-bench` metrics despite sharing the scrape job.
