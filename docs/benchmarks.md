# Benchmarking Strata

[Paper (PDF)](strata.pdf) · [Lifecycle harness](../crates/realistic-bench/README.md) · [Delete benchmark](delete_benchmark.md) · [Store guide](README.md)

## Results from the paper

The [paper](strata.pdf) compares Strata with RocksDB 8.10's integrated BlobDB. The
chart adapts Figure 1 and Tables 4–5 for a single target rate. It shows **device writes
per byte submitted by clients** alongside the space occupied per live payload byte.
Lower is better for both.

![At 12,800 puts/s, random deletes yield 2.90× versus 5.95× writes at 1.192× versus 1.188× space. Known expiry yields 2.3× versus 5.2× writes at 1.084× versus 1.197× space. Strata is listed first.](assets/amplification.svg)

The server used two NVMe drives in RAID 0, 16 KiB values, 30-byte hashed keys, a target of
12,800 puts/s and 1,000 reads/s. Each run applied load for three hours, then stopped client
traffic for ten minutes. BlobDB-4 allowed up to four subcompactions.

- **Random deletes.** With a 40% rewrite threshold, Strata wrote 51% fewer bytes at similar
  space amplification. Both measurements cover minutes 120–178. BlobDB-4 reclaimed more
  during the idle period, reaching 1.091× space amplification versus 1.182× for Strata.
- **Known expiry.** With lazy pointer repair, Strata grouped records by epoch. Device writes
  cover all three hours. Space amplification is the mean during minutes 120–178.
  The harness issued point deletes for BlobDB using an in-memory expiry queue.

The paper uses different builds and settings for the two experiments. In particular,
the random-delete result uses the collection and compaction changes in §8.4. Read
§8.1 for the full configuration and §8.5 for foreground latency.

## Run a small comparison

Run from the repository root. The standalone harness fetches the pinned Walrus
`typed-store` dependency. This short run checks the installation and both engines.
It is too small to measure steady-state collection or reproduce the figure.

```sh
cargo build --locked --manifest-path crates/realistic-bench/Cargo.toml
root="$(mktemp -d)"
for engine in strata blobdb; do
  target/debug/realistic-bench \
    --engine "$engine" --root "$root/$engine" \
    --duration 12s --cleanup-grace 2s \
    --payload-size 16KiB --put-ops-per-second 100 \
    --retention 4s --retention-jitter-percent 50 \
    --read-ops-per-second 20 --sync-interval 1s \
    --space-sample-interval 2s --metrics-listen off
done
```

Check both reports for `correctness_errors=0` and `qualified=true`. Qualification
also depends on read throughput, read tail latency and timely deletes. Each run needs
a fresh directory. The harness leaves its files under `$root` for inspection.

## Configure a longer run

Use a release build, a dedicated volume and matching client settings. The flags below
select the lifetime distributions in §8.1. They are only part of the experimental setup.

| Workload | Workload flags |
| --- | --- |
| FIFO | `--lifetime-mode retention --retention 70m` |
| Random deletes | `--lifetime-mode retention --retention 70m --retention-jitter-percent 50` |
| Known expiry | `--lifetime-mode epoch --epoch-duration 2m --min-future-epoch-offset 20 --future-epochs 50` |

Keep payload size, offered load, read mix, hashing, random seed and effective WAL sync
cadence matched. Check achieved rates and count device writes at the block layer.
The harness's GC byte counters cover only relocated data. They cannot substitute for
total device writes. Report space during the load separately from space after the idle
period.

The [harness guide](../crates/realistic-bench/README.md) covers rate control, engine
settings and [Grafana metrics](../crates/realistic-bench/grafana-dashboard.json).
Use [the focused delete benchmark](delete_benchmark.md) to isolate foreground deletion
and subsequent reclamation.
