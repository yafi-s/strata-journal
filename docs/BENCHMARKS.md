# Measurements

## Group commit, Linux VM

Recorded 2026-12-23. Four vCPUs, ext4 on a virtual disk, Rust 1.97.0.
[Environment](benchmarks/2026-12-23-linux-vm/environment.txt),
[raw results](benchmarks/2026-12-23-linux-vm/group-commit.jsonl).

```sh
cargo bench --bench group_commit    # about 75 s; prints this table at the end
```

Each writer commits one 128-byte put, waits until it is durable, and repeats, for
one second. "Per batch" is `Store::write_batch` behind a mutex, one fsync each.
"Group" is `SharedStore`. Median of 5 rounds, with the range in parentheses.

| Writers | Commits/s per batch | Commits/s group | Ratio | p50 per batch, ms | p50 group, ms | p99 per batch, ms | p99 group, ms | Syncs per batch, group |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 9,727 (8,589–10,069) | 8,894 (8,276–9,817) | 0.9× | 0.08 (0.08–0.09) | 0.09 (0.08–0.09) | 0.39 (0.33–0.42) | 0.45 (0.32–0.49) | 1.000 (1.000–1.000) |
| 2 | 8,962 (8,566–9,871) | 10,480 (8,334–13,416) | 1.2× | 0.09 (0.08–0.10) | 0.16 (0.13–0.18) | 3.10 (2.39–3.84) | 0.66 (0.47–0.96) | 0.684 (0.678–0.712) |
| 4 | 9,077 (7,960–9,975) | 14,536 (13,712–16,028) | 1.6× | 0.09 (0.08–0.10) | 0.23 (0.22–0.26) | 5.56 (3.38–10.25) | 0.85 (0.76–0.98) | 0.404 (0.400–0.407) |
| 8 | 8,038 (7,282–8,786) | 20,108 (19,126–25,570) | 2.5× | 0.10 (0.09–0.11) | 0.36 (0.28–0.38) | 11.93 (7.21–27.50) | 1.10 (1.05–1.17) | 0.224 (0.218–0.227) |
| 16 | 7,841 (7,266–9,274) | 31,546 (26,311–34,116) | 4.0× | 0.10 (0.09–0.11) | 0.47 (0.44–0.56) | 47.33 (21.92–55.88) | 1.33 (1.11–1.96) | 0.122 (0.112–0.126) |
| 32 | 8,554 (8,227–9,459) | 39,802 (36,603–43,013) | 4.7× | 0.09 (0.09–0.11) | 0.77 (0.70–0.82) | 122.96 (89.76–133.62) | 2.23 (1.55–2.74) | 0.065 (0.057–0.069) |
| 64 | 8,986 (8,203–10,000) | 51,472 (49,482–58,893) | 5.7× | 0.09 (0.08–0.11) | 1.19 (0.96–1.24) | 247.13 (210.04–326.18) | 2.91 (2.68–3.72) | 0.040 (0.031–0.042) |

**Sync is cheap here.** An append plus fsync takes 57 to 89 µs at the median. The
filesystem is mounted `nobarrier`, and 2,000 fsyncs sent no flush request to the
device. So fsync waits for the write and the ext4 journal, not for a device cache
flush. These runs measure sharing that cost. They are not evidence of power-loss
durability on this VM, and the ratio will differ on other storage.

**One writer gains nothing.** Its median was 9% lower with group commit; round by
round the ratio ran from 0.88 to 1.01.

**Read the per-batch p50 with care.** `std::sync::Mutex` is unfair: a running
thread retakes the lock before a sleeping one wakes. A few writers go fast while
the rest wait, so p50 stays near one fsync and p99 reaches 47 ms at 16 writers.
Group commit serves writers in order: p50 is higher, p99 is far lower.

**Groups average half the writers**, 8.2 batches at 16 writers. While one group
syncs, only the writers outside it can queue. See
[the tradeoff](DESIGN.md#group-commit).

## Version 0.1 against 0.2, same VM

One writer, one put per batch, eight alternating 3-second runs each: 0.1 had a
median of 8,112/s (7,708 to 10,125), 0.2 of 8,516/s (6,929 to 10,353). The ranges
overlap; there is no measurable difference.
[Raw results and program](benchmarks/2026-12-23-linux-vm/single-writer-old-vs-new.txt).

The batch-size benchmark below, five alternating runs of 200 batches each:

| Operations per batch | Ops/s 0.1 | Ops/s 0.2 | Reopen 0.1 | Reopen 0.2 | Compact 0.1 | Compact 0.2 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 9,033 | 6,880 | 0.35 ms | 0.46 ms | 0.92 ms | 1.10 ms |
| 32 | 115,500 | 135,000 | 7.5 ms | 4.8 ms | 9.9 ms | 6.4 ms |
| 256 | 359,800 | 477,700 | 59.9 ms | 34.4 ms | 69.9 ms | 33.2 ms |

A table-driven CRC32C replaced the bitwise one, which probably explains most of the
difference at 32 and 256; it was not measured alone. The first row has only 200 commits per run; the longer
comparison above did not reproduce its gap. Reopen now also rewrites and syncs the
last append. [Raw results](benchmarks/2026-12-23-linux-vm/journal-old-vs-new.jsonl).

## Batch size, Apple M2 (version 0.1)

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
The benchmark calls `sync_all`, which is `F_FULLFSYNC` on macOS; it does not
establish hardware power-loss durability. The standalone compiler installation emitted a
debug-info stripping warning; compilation and benchmark execution completed.

Validation passed locally: CRC32C check vector, atomic batches and prefix reads,
all final-batch truncation points, complete-file bit flips, process kill/recovery,
compaction and stable locking, incomplete first creation, rejected batches, and
fail-stop I/O handling. `cargo clippy --all-targets -- -D warnings` passed.
