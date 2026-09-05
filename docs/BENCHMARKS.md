# Local durability/batching measurements

Recorded 2026-09-04 (America/Chicago). Apple M2, macOS 26.5.2, arm64,
Rust 1.98.1, release profile with thin LTO, local temporary directory. No external
database baseline. One uncontrolled local run, without cache flushing or CPU pinning.

| Operations per batch | Operations/sec | Commit p50 | Commit p99 | Reopen |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 370 | 2.982 ms | 4.179 ms | 0.77 ms |
| 32 | 9,537 | 3.673 ms | 4.732 ms | 11.70 ms |
| 256 | 68,200 | 3.945 ms | 5.966 ms | 74.02 ms |

Each row commits 200 batches, with unique keys and 128-byte values. Every batch
calls `sync_all`; there is no unsynchronized mode hidden in the faster rows.
Larger batches amortize synchronization over more operations while increasing
individual commit work and transaction size. They do not reduce the cost of a
single independently durable write.

[Raw results](benchmarks/local.jsonl) also include compaction timing and log bytes.
Reopen reads from a warm OS cache; it is not a cold-disk recovery benchmark.
Compaction in this append-unique workload has little obsolete data to remove;
the overwrite-heavy compaction test separately verifies that old versions shrink.

```sh
cargo bench --bench journal
```

Timing uses `Instant`. Per-commit samples surround `write_batch`; aggregate
throughput also includes batch construction. Percentiles use sorted samples and
an empirical lower index, with only 200 observations. Results depend strongly on
the filesystem, device, concurrent I/O, and platform synchronization semantics.
The benchmark calls the normal platform sync primitive; it does not establish
hardware power-loss durability. The standalone compiler installation emitted a
debug-info stripping warning; compilation and benchmark execution completed.

Validation passed locally: CRC32C check vector, atomic batches and prefix reads,
all final-batch truncation points, complete-file bit flips, process kill/recovery,
compaction and stable locking, incomplete first creation, rejected batches, and
fail-stop I/O handling. `cargo clippy --all-targets -- -D warnings` passed.
