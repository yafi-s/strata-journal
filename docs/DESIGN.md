# Format and recovery contract

## File format, version 1

All integers are little-endian. The journal begins with the eight bytes `STRATA01`.
Each frame contains:

| Field | Bytes | Meaning |
| --- | --- | --- |
| payload_length | 4 | 12..16,777,216 bytes |
| length_complement | 4 | Bitwise complement of payload_length |
| checksum | 4 | CRC32C of payload bytes |
| sequence | 8 | Batch sequence; first frame may be a compacted snapshot |
| operation_count | 4 | Number of following mutations |
| operations | variable | Repeated tag:u8, key_length:u32, value_length:u32, key, value |

Tag 1 is put; tag 2 is delete and requires zero value length. Keys are 1..65,536
bytes. Duplicate keys within a batch are legal and applied in order. Subsequent
frames increment the sequence by one. Compaction writes a first frame at the
current sequence, including an empty frame for an empty snapshot.

Length and complement detect a single-bit length corruption before it can be
mistaken for a torn payload. CRC detects accidental payload damage, not an
adversary. Bounds are checked before allocating or slicing. Decoding requires
exact payload consumption and validates all operations before exposing any of
them. Recovery memory includes live data plus one bounded encoded/decoded batch.

## What happens at a crash boundary

| Interruption | Recovery behavior |
| --- | --- |
| First file creation, partial valid magic | Complete and synchronize the header |
| Incomplete final frame header | Truncate to the previous frame boundary |
| Valid header but incomplete final payload | Truncate to the previous frame boundary |
| Complete frame with bad checksum or malformed payload | Error; preserve bytes for investigation |
| Complete frame written but acknowledgement not observed | Batch may be present; outcome is uncertain |
| Partial `journal.compacting` file | Ignore it; current journal remains authoritative |
| Replacement synchronized, before rename | Old journal remains authoritative |
| Rename completed and directory synchronized | Replacement is authoritative |

Before the rename's directory synchronization, a machine crash may recover either
old or new name state subject to the filesystem contract. Both versions encode
the same logical state. The OS lock is attached to `LOCK`, not the replaced
journal inode, so compaction does not accidentally allow a second owner.

## Fail-stop I/O semantics

`write_batch` validates and allocates its frame before marking the handle poisoned.
After that point, write/sync errors leave it poisoned. Reads and writes reject the
handle because the caller cannot know whether the log now contains a complete
durable transaction. Compaction uses the same fail-stop rule. A successful reopen
rebuilds authoritative state from the journal.

No attempt is made to salvage a complete damaged frame, skip interior corruption,
or automatically regenerate a missing live journal from an orphan compaction
file. Such guesses could silently acknowledge data loss. A truncated suffix is
treated as an interrupted append, so arbitrary external truncation cannot be
distinguished from an interrupted write. Backups remain necessary.

## Assumptions and limits

The tested fault model covers process interruption, prefix-truncated appends,
accidental corruption, and interrupted compaction preparation. It does not emulate
all device reorderings, torn sectors that overwrite earlier committed data, or
filesystem bugs. `sync_all` is the platform primitive; no separate macOS
`F_FULLFSYNC` request is issued. This project does not claim stronger hardware
power-loss guarantees than the platform provides.

SQLite's [atomic commit discussion](https://www.sqlite.org/atomiccommit.html) is
useful background on why filesystem assumptions and flush boundaries matter.
Strata uses its own append-only framing protocol; it does not implement SQLite's
rollback-journal algorithm.

## Next work

A chunked snapshot format would remove the 16 MiB compaction ceiling. Doing that
correctly requires an explicit snapshot commit marker or generation manifest so
recovery cannot mistake a partially written collection of chunks for a complete
snapshot. Replication and MVCC would be separate architectural changes.

Process-spawning crash tests use a separate executable from rapid lock reopen
tests. On Unix, a child can transiently inherit a file description before exec;
the inherited reference can keep an advisory lock alive after the parent closes
its own descriptor. Applications should treat `WouldBlock` as ownership contention.
