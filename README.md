# strata-journal

[![CI](https://github.com/yafi-s/strata-journal/actions/workflows/ci.yml/badge.svg)](https://github.com/yafi-s/strata-journal/actions/workflows/ci.yml)

**A dependency-free Rust key-value journal with atomic write batches and explicit recovery rules.**

The interesting part of durable storage is the failure boundary. Strata commits a
batch by appending one checksummed frame and syncing it. Concurrent writers share
that sync. After a crash, every acknowledged batch is present and every other
batch is there completely or not at all.

**How that is checked.** A deterministic simulator replaces the filesystem, crashes
at every I/O step of seeded workloads, loses, tears, and reorders whatever was not
synced, fails fsyncs, and compares the recovered store with a model. Version 0.1
passed its process-kill and truncation tests, and fails here: a torn tail could make
the store refuse to open, and a process kill or failed fsync followed by power loss
could lose data it had acknowledged or shown.

| Version | Crash points | Recoveries checked | Violations |
| --- | ---: | ---: | ---: |
| 0.1 algorithm, 2 × 12 seeds | 1,188 | 8,155 | 1,491 |
| 0.2, 2 × 300 seeds | 29,447 | 590,970 | 0 |

Violations are failed recoveries, not distinct bugs. The checker also has to fail on
three deliberately broken filesystems. Raw output:
[0.1](docs/benchmarks/2026-12-23-linux-vm/sim-v1-algorithm.txt),
[0.2](docs/benchmarks/2026-12-23-linux-vm/sim-0.2.0.txt),
[removing each safety step](docs/benchmarks/2026-12-23-linux-vm/mutations.txt).

**What group commit buys.** On a 4-core Linux VM where fsync takes about 80 µs, 16
writers commit 31,500 batches/s with one fsync per 8 batches, against 7,800/s with
one fsync each: 4.0×. A single writer gains nothing (9% slower in that run). [Measurements](docs/BENCHMARKS.md).

Systems research project, built with AI assistance. Intended for studying embedded
storage semantics; not a replacement for a production database.

## Run it

Rust 1.85+ on Linux or macOS, on a local filesystem. No external crates.

```sh
cargo test
STRATA_SIM_SEEDS=300 cargo test --release --lib sim_ -- --nocapture  # the 0.2 row above, about 60 s
cargo bench --bench group_commit                                    # about 75 seconds
cargo clippy --all-targets -- -D warnings
mkdir -p data
cargo run -- data put config/model small
cargo run -- data get config/model
cargo run -- data scan config/
cargo run -- data compact
cargo run -- data stats
```

## Library API

```rust,no_run
use strata_journal::{Mutation, Store};

# fn main() -> std::io::Result<()> {
std::fs::create_dir_all("data")?;
let mut store = Store::open("data")?;
let sequence = store.write_batch(vec![
    Mutation::Put(b"job/42/state".to_vec(), b"ready".to_vec()),
    Mutation::Delete(b"job/42/lease".to_vec()),
])?;
assert_eq!(store.get(b"job/42/state")?, Some(&b"ready"[..]));
println!("durable batch {sequence}");
# Ok(())
# }
```

When several threads write, share one handle so they also share fsyncs:

```rust,no_run
use strata_journal::{is_uncertain, Mutation, SharedStore, Store};

# fn main() -> std::io::Result<()> {
let store = SharedStore::from(Store::open("data")?);
std::thread::scope(|scope| {
    for worker in 0..16 {
        let store = store.clone();
        scope.spawn(move || {
            let batch = vec![Mutation::Put(format!("worker/{worker}").into(), b"up".to_vec())];
            match store.write_batch(batch) {
                Ok(sequence) => println!("durable batch {sequence}"),
                Err(e) if is_uncertain(&e) => println!("reopen to find out: {e}"),
                Err(e) => println!("not committed: {e}"),
            }
        });
    }
});
# Ok(())
# }
```

Operations within a batch execute in order. A value may be empty; a key may not.
An error during a write or synchronization has an **uncertain commit outcome**:
the handle becomes unusable until closed and reopened. Validation errors leave
the handle usable. Applications needing retry deduplication must supply their own
transaction identifiers.

## Design at a glance

| Property | Implementation |
| --- | --- |
| Ownership | Exclusive advisory `flock` on a stable sidecar file |
| Atomic visibility | Decode/validate whole frame before applying mutations |
| Acknowledgement | Append + `sync_all`, then update in-memory state |
| Group commit | Front writer leads: one append and one sync for everything queued |
| Corruption detection | CRC32C over header and payload, sequence continuity |
| Torn tail or damage? | Each frame records where its append began, proving what was synced |
| Recovery | Discard an interrupted append; refuse damage to synced data; re-sync the rest |
| Compaction | Stream snapshot frames, sync replacement, rename, sync directory |
| Reads | Ordered in-memory index, bounded prefix scans, no waiting on the disk |

```mermaid
flowchart LR
    A[Writer A: encode] --> Queue
    B[Writer B: encode] --> Queue
    C[Writer C: encode] --> Queue
    Queue --> Append[Leader: one append]
    Append --> Sync[One file sync]
    Sync --> Apply[Apply mutations]
    Apply --> Ack[Acknowledge every batch]
    Append -. I/O error .-> Poison[Every waiter gets an uncertain error; reopen]
    Sync -. I/O error .-> Poison
```

## Evidence

- [File format and crash model](docs/DESIGN.md)
- [Crash simulator](src/sim.rs) and [the cases it found](src/tests.rs)
- [Recovery tests](tests/recovery.rs) and [process-kill tests](tests/crash.rs)
- [Group commit and batch-size measurements](docs/BENCHMARKS.md)
- [Review guide](docs/REVIEW.md)

## Boundaries

All live keys and values fit in RAM. A batch is limited to 16 MiB encoded; the
store is not. There is one owning process, no concurrent read-only process, no
MVCC, replication, encryption, network filesystem support, or protection against a
malicious actor rewriting checksums. Opening a version 0.1 journal upgrades it to
format 2, one way.

Durability is conditional on the filesystem and device honoring synchronization
and atomic rename. The simulator tests the journal against a
[stated model](docs/DESIGN.md#what-the-simulator-models) of power loss; no machine
was actually unplugged. If the last acknowledged append later loses a whole sector
to zeros, that is indistinguishable from an interrupted append and is discarded.
The store directory must already exist; the caller owns durable provisioning of
its ancestor directories. Do not remove the lock file while a store is open.

MIT licensed. Companion projects: [price-time](https://github.com/yafi-s/price-time)
and [tailgate](https://github.com/yafi-s/tailgate).
