# strata-journal

[![CI](https://github.com/yafi-s/strata-journal/actions/workflows/ci.yml/badge.svg)](https://github.com/yafi-s/strata-journal/actions/workflows/ci.yml)

**A dependency-free Rust key-value journal with atomic write batches and explicit recovery rules.**

The interesting part of durable storage is the failure boundary. Strata encodes an
entire transaction in one length-checked CRC32C frame, synchronizes it before
acknowledgement, and exposes its mutations together. Recovery discards only a
structurally incomplete final frame; a complete corrupted frame fails closed.

The test suite truncates the last batch at **every byte boundary**, flips a bit in
**every byte of a complete journal**, and kills a writer after acknowledged batches
to verify recovery and lock release. Compaction keeps the live journal authoritative
until a synchronized replacement is atomically renamed.

Systems research project, built with AI assistance. Intended for studying embedded
storage semantics; not a replacement for a production database.

## Run it

Rust 1.85+ on Linux or macOS, on a local filesystem. No external crates.

```sh
cargo test
cargo clippy --all-targets -- -D warnings
mkdir -p data
cargo run -- data put config/model small
cargo run -- data get config/model
cargo run -- data scan config/
cargo run -- data compact
cargo run -- data stats
cargo bench --bench journal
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
| Corruption detection | Length and complement, bounds, CRC32C, sequence continuity |
| Recovery | Stream frames; truncate incomplete suffix and synchronize repair |
| Compaction | Write snapshot, sync replacement, rename, sync directory |
| Reads | Ordered in-memory index, borrowed values, bounded prefix scans |

```mermaid
flowchart LR
    Batch[Validate batch] --> Encode[Encode frame + CRC32C]
    Encode --> Append[Append journal]
    Append --> Sync[File sync]
    Sync --> Apply[Apply all mutations]
    Apply --> Ack[Acknowledge sequence]
    Append -. I/O error .-> Poison[Poison handle; reopen]
    Sync -. I/O error .-> Poison
```

## Evidence

- [File format and crash model](docs/DESIGN.md)
- [Recovery tests](tests/recovery.rs) and [isolated process-kill test](tests/crash.rs)
- [Measured batch-size tradeoffs](docs/BENCHMARKS.md)
- [Review guide](docs/REVIEW.md)

## Boundaries

All live keys and values fit in RAM. Transactions are limited to 16 MiB encoded;
compaction currently requires the live snapshot to fit in one such frame. Large
stores can still append, but compaction returns an error before replacing the
journal. There is one owning process, no concurrent read-only process, no MVCC,
replication, encryption, network filesystem support, or protection against a
malicious actor rewriting checksums.

Durability is conditional on the filesystem and device honoring synchronization
and atomic rename. Process-kill tests do not prove survival of actual power loss.
The store directory must already exist; the caller owns durable provisioning of
its ancestor directories. Do not remove the lock file while a store is open.

MIT licensed. Companion projects: [price-time](https://github.com/yafi-s/price-time)
and [tailgate](https://github.com/yafi-s/tailgate).
