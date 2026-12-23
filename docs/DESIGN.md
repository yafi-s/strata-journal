# Format and recovery contract

## File format, version 2

All integers are little-endian. A journal is the eight bytes `STRATA02`, then a
snapshot, then zero or more batches. Everything after the magic is frames:

| Field | Bytes | Meaning |
| --- | --- | --- |
| marker | 4 | `SFRM` |
| kind | 4 | 1 batch, 2 snapshot part, 3 snapshot end |
| payload_length | 4 | At most 16,777,216 |
| zero_sectors | 4 | All-zero 512-byte sector pieces that payload and trailer legitimately contain |
| sequence | 8 | Batch sequence, or the sequence the snapshot represents |
| group_start | 8 | File offset where the append containing this frame began |
| payload_crc | 4 | CRC32C of the payload |
| header_crc | 4 | CRC32C of the 36 bytes above, then this frame's own file offset |
| header_end | 4 | `A5 A5 A5 A5` |
| payload | variable | See below |
| trailer | 4 | `A5 A5 A5 A5` |

A batch or snapshot-part payload is `count:u32`, then `count` operations: tag:u8,
key_length:u32, value_length:u32, key, value. Tag 1 is put; tag 2 is delete and
requires zero value length. Keys are 1..65,536 bytes. Duplicate keys within a
batch are legal and applied in order. The snapshot-end payload is the total key
count as a u64. A new journal starts with an empty snapshot at sequence 0, so
every version 2 file has the same shape.

CRC detects accidental damage, not an adversary. Bounds are checked before
allocating or slicing. A frame is decoded completely before any of it is applied.

## The one ordering rule

An append is written with one `pwrite` and synced before the next append starts.
So at any moment only the last append can be partly missing, and `group_start`
in any intact frame proves that everything before that offset was synced.

## Recovery

Recovery reads frames in order. When a frame at offset X is not intact:

1. **X is inside the snapshot**: refuse. A snapshot is synced before it is named.
2. **Any later intact header has `group_start` greater than X**: refuse. X had
   been synced, so this is damage to acknowledged data, whatever it looks like.
3. **The file ends before the frame does, or a sector the frame covers is
   unexpectedly all zeros**: an interrupted append. Discard from X.
4. **Otherwise**: refuse. Losing unsynced writes does not change bytes to other
   nonzero bytes.

Refusing returns `InvalidData` and leaves the file untouched. `zero_sectors` is
what lets rule 3 distinguish a value full of zeros from a sector that never
reached the disk. The markers at both ends of the header, and the trailer, make
every other sector piece nonzero.

Before returning, recovery rewrites the last append in place with the bytes it
read, truncates any discarded tail, syncs the file, and syncs the directory:

- **Why rewrite**: after a failed `fsync`, Linux can mark dirty pages clean
  without having written them. Reading them back succeeds, and another `fsync`
  succeeds without writing them. Rewriting makes them dirty again. Only the last
  append can be in this state.
- **Why the directory**: the process may have died after the compaction rename
  but before its directory sync. Appending to the new file without that sync lets
  a power loss bring back the old file, without the new batches.

| Interruption | Recovery behavior |
| --- | --- |
| Creation or compaction, before the rename | Old journal, or no journal, is authoritative |
| After the rename, before the directory sync | Either file; both hold the same logical state |
| During an append | Batches of that append: a prefix survives, each whole or absent |
| After the sync, before the caller sees success | The batch is present; the caller cannot know |
| During recovery itself | Recovery is repeated; the same rules apply |

The OS lock is attached to `LOCK`, not the replaced journal inode, so compaction
does not accidentally allow a second owner.

## Group commit

`SharedStore` queues encoded batches. The writer at the front becomes the leader:
it takes the run of batches behind it (up to 4 MiB), appends them with one write
and one sync, applies them to the in-memory map, answers every waiter, and wakes
the next writer in line to lead. Encoding and checksumming happen before queueing,
outside every lock.

- **Atomicity** is per batch, not per group. Each batch has its own frame. If a
  crash interrupts a group, a prefix of its batches can survive.
- **Visibility**: readers see a batch only after its sync, and do not wait for
  the disk.
- **Failure**: if the write or sync fails, every batch in the group gets an error
  for which `is_uncertain` is true. Batches still queued were never written and
  get a plain error. The handle is then unusable. A leader that panics answers
  its group the same way from a drop guard.
- **Bounds**: 1,024 batches or 64 MiB queued, counting the group being written.
  Further writers block. All limits are configurable.
- **Compaction** takes its turn in the same queue, so it cannot be starved.
- **No timer**: a leader never waits for company, so a lone writer pays no delay.
  The cost is group size. While one group syncs, only the writers outside it can
  queue, so in a closed loop groups average about half the writers. A short wait
  before writing would make larger groups and add latency on fast devices.

## Compaction

The snapshot is written in frames of about 1 MiB to `journal.compacting`, synced,
renamed over `journal`, and the directory synced. The snapshot-end frame carries
the key count. Extra memory is two frame buffers, not a copy of the store. A leftover
`journal.compacting` is unlinked rather than truncated, because a crash during
rename may leave both names on one file.

## Version 1 journals

A version 1 journal (`STRATA01`) is replayed by its old rules and rewritten as a
version 2 snapshot when opened. The old file stays authoritative until the rename.
The upgrade is one-way: version 0.1 of this crate cannot open the result.

Version 1 did not checksum the payload length. Damage that enlarged a length and
kept its complement consistent looked like an incomplete append, and version 0.1
discarded it and every frame after it. The version 1 reader now refuses if an
intact later frame follows. Fixtures written by version 0.1 are in
[`tests/fixtures`](../tests/fixtures).

## Fail-stop I/O semantics

After a write or sync error the handle rejects reads and writes, because the
caller cannot know whether the log now contains a complete durable batch. A short
write counts as an error: continuing could leave a sector holding part of a frame
and then zeros, which recovery would have to call corruption. Compaction uses the
same fail-stop rule. Reopening rebuilds authoritative state from the journal.

## What the simulator models

[`src/sim.rs`](../src/sim.rs) replaces the filesystem below the journal. Every
write, sync, truncate, create, unlink, rename, and directory sync is a step.

- **Power loss**: each 512-byte sector independently keeps its old content or any
  version written since the last sync. File length lands anywhere it has been
  since then, or between. Directory operations survive independently, and a
  rename may leave both names.
- **Failed sync**: a random subset of dirty sectors reaches disk, all are marked
  clean, and the cache keeps or drops the lost bytes.
- **Failed or short writes**, and process death that keeps the page cache.

Each seeded workload is crashed at every step. Each crash gives four states: one
process kill and three power losses. Each state is recovered, and also crashed at
every step of its own recovery. The checker compares the whole map: all
acknowledged batches, then some prefix of the batches in flight, each whole.
Whatever recovery shows must then survive another power loss.

This is harsher than ext4 with `data=ordered`, which does not normally expose
zeros inside a new file length. It is a model, not a device.

## Assumptions and limits

- A 512-byte sector is written completely or not at all.
- An unwritten sector inside the file reads as zeros. A filesystem that exposes
  stale nonzero blocks there makes the store refuse to open.
- Rename is atomic: a crash never leaves `journal` missing.
- After a failed sync, length and directory changes stay pending or the
  filesystem stops accepting writes. They are not silently forgotten.
- **Unresolvable case**: if the last acknowledged append later loses a whole
  sector to zeros, or the file is cut short from outside, nothing after it proves
  it was synced, so it is treated as an interrupted append.
  `recovered_tail_bytes` reports the discarded length.
- `sync_all` is `fsync` on Linux and `F_FULLFSYNC` on macOS. Neither helps if the
  device or hypervisor lies.
- Rapid reopen: on Unix, a child process can briefly inherit the lock descriptor
  before exec. Treat `WouldBlock` as ownership contention.

SQLite's [atomic commit discussion](https://www.sqlite.org/atomiccommit.html) is
useful background on why filesystem assumptions and flush boundaries matter.
Strata uses its own append-only framing protocol.

Replication and MVCC would be separate architectural changes.
