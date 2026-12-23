//! The log itself: recovery, group append, and compaction. Holds no keys.
use crate::codec::*;
use crate::fs::{Fs, LogFile};
use crate::{uncertain, v1, Mutation, Stats};
use std::collections::BTreeMap;
use std::io;
use std::sync::Arc;

pub(crate) type Data = BTreeMap<Vec<u8>, Vec<u8>>;

const LIVE: &str = "journal";
const REPLACEMENT: &str = "journal.compacting";
/// Snapshot frames are cut at about this size, so compaction needs this much
/// buffer (or one larger entry) however big the store is. Unit tests shrink it
/// so that small simulated stores still produce multi-frame snapshots.
const SNAPSHOT_CHUNK: usize = if cfg!(test) { 4096 } else { 1024 * 1024 };

pub(crate) fn apply(data: &mut Data, ops: Vec<Mutation>) {
    for op in ops {
        match op {
            Mutation::Put(k, v) => {
                data.insert(k, v);
            }
            Mutation::Delete(k) => {
                data.remove(&k);
            }
        }
    }
}

pub(crate) struct Journal {
    fs: Arc<dyn Fs>,
    log: Box<dyn LogFile>,
    len: u64,
    pub sequence: u64,
    pub poisoned: bool,
    commits: u64,
    commit_syncs: u64,
    // Last field: ownership is released only after the log is closed.
    _lock: Box<dyn Send + Sync>,
}

/// State read back from a journal.
#[derive(Default)]
pub(crate) struct Recovered {
    pub data: Data,
    pub sequence: u64,
    /// End of the last intact frame.
    pub end: u64,
    /// Start of the last append, the only bytes that may not be durable.
    group_start: u64,
}

/// Buffered positional reads.
pub(crate) struct Reader<'a> {
    file: &'a dyn LogFile,
    len: u64,
    buffer: Vec<u8>,
    base: u64,
}
impl<'a> Reader<'a> {
    fn new(file: &'a dyn LogFile) -> io::Result<Self> {
        Ok(Self {
            file,
            len: file.len()?,
            buffer: Vec::new(),
            base: 0,
        })
    }
    pub fn len(&self) -> u64 {
        self.len
    }
    /// The caller checks that the range is inside the file.
    pub fn at(&mut self, offset: u64, n: usize) -> io::Result<&[u8]> {
        let end = offset + n as u64;
        if offset < self.base || end > self.base + self.buffer.len() as u64 {
            let want = (n.max(256 * 1024) as u64).min(self.len.saturating_sub(offset)) as usize;
            self.buffer.resize(want, 0);
            self.base = offset;
            let mut filled = 0;
            while filled < want {
                match self
                    .file
                    .read_at(&mut self.buffer[filled..], offset + filled as u64)?
                {
                    0 => return Err(io::ErrorKind::UnexpectedEof.into()),
                    read => filled += read,
                }
            }
            if want < n {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
        }
        let start = (offset - self.base) as usize;
        Ok(&self.buffer[start..start + n])
    }
}

/// A single `pwrite`. A short write on a local regular file means the disk or a
/// size limit is full. Continuing could leave a sector that is half this frame
/// and half zeros, which recovery could not tell from corruption, so stop.
fn write_once(file: &dyn LogFile, bytes: &[u8], offset: u64) -> io::Result<()> {
    if file.write_at(bytes, offset)? == bytes.len() {
        Ok(())
    } else {
        Err(io::Error::new(io::ErrorKind::WriteZero, "short write"))
    }
}

enum Frame {
    Intact {
        header: Header,
        end: u64,
    },
    /// Consistent with an append whose sectors did not all reach the disk.
    Torn,
    /// Bytes changed in a way losing unsynced writes cannot explain.
    Damaged,
}

fn read_frame(reader: &mut Reader, offset: u64) -> io::Result<Frame> {
    if reader.len - offset < HEADER as u64 {
        return Ok(Frame::Torn);
    }
    let bytes = reader.at(offset, HEADER)?;
    let Some(header) = Header::decode(bytes, offset) else {
        // An intact header starts and ends with nonzero bytes, so each sector
        // it touches has a nonzero piece unless that sector was lost.
        return Ok(match zero_sectors(offset, bytes) {
            0 => Frame::Damaged,
            _ => Frame::Torn,
        });
    };
    let header = header?;
    let body = offset + HEADER as u64;
    let end = body + u64::from(header.payload_len) + TRAILER.len() as u64;
    if end > reader.len {
        return Ok(Frame::Torn);
    }
    let bytes = reader.at(body, (end - body) as usize)?;
    let (payload, trailer) = bytes.split_at(header.payload_len as usize);
    if crc32c(payload) == header.payload_crc && trailer == TRAILER {
        return Ok(Frame::Intact { header, end });
    }
    Ok(match zero_sectors(body, bytes) > header.zero_sectors {
        true => Frame::Torn,
        false => Frame::Damaged,
    })
}

/// Does an intact later header prove that `offset` had already been synced?
fn known_durable(reader: &mut Reader, offset: u64) -> io::Result<bool> {
    let mut at = offset + 1;
    while at + HEADER as u64 <= reader.len {
        let bytes = reader.at(at, HEADER)?;
        if Header::could_start(bytes) {
            if let Some(Ok(header)) = Header::decode(bytes, at) {
                if header.group_start > offset {
                    return Ok(true);
                }
            }
        }
        at += 1;
    }
    Ok(false)
}

fn replay(reader: &mut Reader) -> io::Result<Recovered> {
    let mut out = Recovered {
        end: MAGIC.len() as u64,
        group_start: MAGIC.len() as u64,
        ..Recovered::default()
    };
    // The snapshot was synced before the file took its name, so any damage to
    // it is corruption and never an interrupted append.
    loop {
        let offset = out.end;
        let Frame::Intact { header, end } = read_frame(reader, offset)? else {
            return Err(invalid("damaged snapshot"));
        };
        if offset > MAGIC.len() as u64 && header.sequence != out.sequence {
            return Err(invalid("snapshot sequence mismatch"));
        }
        out.sequence = header.sequence;
        out.end = end;
        let payload = reader.at(offset + HEADER as u64, header.payload_len as usize)?;
        match header.kind {
            Kind::Snapshot => apply(&mut out.data, decode_ops(payload)?),
            Kind::SnapshotEnd if payload == (out.data.len() as u64).to_le_bytes() => break,
            Kind::SnapshotEnd => return Err(invalid("snapshot key count mismatch")),
            Kind::Batch => return Err(invalid("snapshot has no end")),
        }
    }
    let snapshot_end = out.end;
    out.group_start = snapshot_end;
    while out.end < reader.len {
        let offset = out.end;
        let (header, end) = match read_frame(reader, offset)? {
            Frame::Intact { header, end } => (header, end),
            Frame::Torn if !known_durable(reader, offset)? => break,
            _ => return Err(invalid("damaged frame")),
        };
        if header.kind != Kind::Batch {
            return Err(invalid("unexpected snapshot frame"));
        }
        if Some(header.sequence) != out.sequence.checked_add(1) {
            return Err(invalid("sequence discontinuity"));
        }
        let continues = header.group_start == out.group_start && offset > snapshot_end;
        if header.group_start != offset && !continues {
            return Err(invalid("inconsistent group boundary"));
        }
        let payload = reader.at(offset + HEADER as u64, header.payload_len as usize)?;
        apply(&mut out.data, decode_ops(payload)?);
        out.sequence = header.sequence;
        out.group_start = header.group_start;
        out.end = end;
    }
    Ok(out)
}

/// Make recovered state durable before anyone can observe it.
///
/// Reading a frame back proves only that it is in the page cache. If an earlier
/// sync failed, Linux may have marked its pages clean without writing them, and
/// another sync would then report success and still not write them. Rewriting
/// the same bytes makes them dirty again. Only the last append can be in that
/// state: a later one starts only after the previous sync succeeded.
fn settle(fs: &dyn Fs, reader: &mut Reader, state: &Recovered) -> io::Result<()> {
    // Round down so the sector shared with the next append is included even
    // when no append survived. If an earlier attempt to truncate a torn tail
    // failed to sync, that sector may still hold the tail's bytes on disk.
    let mut offset = state.group_start.min(state.end - 1) / SECTOR * SECTOR;
    while offset < state.end {
        let n = (state.end - offset).min(SNAPSHOT_CHUNK as u64) as usize;
        let bytes = reader.at(offset, n)?.to_vec();
        write_once(reader.file, &bytes, offset)?;
        offset += n as u64;
    }
    if state.end < reader.len {
        reader.file.set_len(state.end)?;
    }
    reader.file.sync()?;
    // The process may have died between a rename and its directory sync.
    fs.sync_dir()
}

/// Write a complete version 2 journal beside the live one, then publish it.
fn replace(fs: &dyn Fs, sequence: u64, data: &Data) -> io::Result<(Box<dyn LogFile>, u64)> {
    // Never truncate an existing file here: after a crash during rename both
    // names may refer to the live journal.
    fs.remove(REPLACEMENT)?;
    let file = fs.create(REPLACEMENT)?;
    let start = MAGIC.len() as u64;
    write_once(&*file, MAGIC, 0)?;
    let mut offset = start;
    let mut emit = |kind, payload: &[u8]| {
        let mut frame = Vec::with_capacity(HEADER + payload.len() + TRAILER.len());
        push_frame(
            &mut frame,
            offset,
            start,
            kind,
            sequence,
            payload,
            crc32c(payload),
        );
        write_once(&*file, &frame, offset)?;
        offset += frame.len() as u64;
        io::Result::Ok(())
    };
    let mut chunk = vec![0; 4];
    let mut count = 0u32;
    for (key, value) in data {
        let size = 9 + key.len() + value.len();
        if count > 0 && chunk.len() + size > SNAPSHOT_CHUNK {
            chunk[..4].copy_from_slice(&count.to_le_bytes());
            emit(Kind::Snapshot, &chunk)?;
            chunk.truncate(4);
            count = 0;
        }
        put_op(&mut chunk, 1, key, value);
        count += 1;
    }
    if count > 0 {
        chunk[..4].copy_from_slice(&count.to_le_bytes());
        emit(Kind::Snapshot, &chunk)?;
    }
    emit(Kind::SnapshotEnd, &(data.len() as u64).to_le_bytes())?;
    file.sync()?;
    fs.rename(REPLACEMENT, LIVE)?;
    fs.sync_dir()?;
    Ok((file, offset))
}

impl Journal {
    /// Returns the journal, its live data, and how many trailing bytes of an
    /// interrupted append were discarded.
    pub fn open(fs: Arc<dyn Fs>) -> io::Result<(Self, Data, u64)> {
        let lock = fs.lock()?;
        let mut discarded = 0;
        let (log, len, state) = match fs.open(LIVE)? {
            None => {
                let (log, len) = replace(&*fs, 0, &Data::new())?;
                (log, len, Recovered::default())
            }
            Some(log) => {
                let mut reader = Reader::new(&*log)?;
                let n = reader.len.min(MAGIC.len() as u64) as usize;
                let magic: Vec<u8> = reader.at(0, n)?.to_vec();
                if magic == MAGIC {
                    let state = replay(&mut reader)?;
                    settle(&*fs, &mut reader, &state)?;
                    discarded = reader.len - state.end;
                    (log, state.end, state)
                } else if MAGIC_V1.starts_with(&magic) {
                    let state = v1::replay(&mut reader)?;
                    discarded = reader.len - state.end;
                    let (log, len) = replace(&*fs, state.sequence, &state.data)?;
                    (log, len, state)
                } else {
                    return Err(invalid("unsupported journal format"));
                }
            }
        };
        let journal = Self {
            fs,
            log,
            len,
            sequence: state.sequence,
            poisoned: false,
            commits: 0,
            commit_syncs: 0,
            _lock: lock,
        };
        Ok((journal, state.data, discarded))
    }

    /// Counters owned by the log; the caller fills in the rest.
    pub fn stats(&self) -> Stats {
        Stats {
            sequence: self.sequence,
            keys: 0,
            log_bytes: self.len,
            recovered_tail_bytes: 0,
            commits: self.commits,
            commit_syncs: self.commit_syncs,
        }
    }

    pub fn healthy(&self) -> io::Result<()> {
        match self.poisoned {
            true => Err(poisoned()),
            false => Ok(()),
        }
    }

    /// Append all batches with one write and one sync. On success they hold the
    /// consecutive sequences ending at `self.sequence`. On an I/O error any
    /// prefix of them may survive, so the journal refuses further use.
    pub fn commit(&mut self, batches: &[Encoded]) -> io::Result<()> {
        self.healthy()?;
        let last = self
            .sequence
            .checked_add(batches.len() as u64)
            .ok_or_else(|| invalid("sequence exhausted"))?;
        let overhead = HEADER + TRAILER.len();
        let size = batches.iter().map(|b| b.payload.len() + overhead).sum();
        let mut bytes = Vec::with_capacity(size);
        for (sequence, batch) in (self.sequence + 1..).zip(batches) {
            push_frame(
                &mut bytes,
                self.len,
                self.len,
                Kind::Batch,
                sequence,
                &batch.payload,
                batch.crc,
            );
        }
        self.poisoned = true;
        write_once(&*self.log, &bytes, self.len)
            .and_then(|()| self.log.sync())
            .map_err(|error| uncertain(Arc::new(error)))?;
        self.poisoned = false;
        self.commits += batches.len() as u64;
        self.commit_syncs += 1;
        self.len += bytes.len() as u64;
        self.sequence = last;
        Ok(())
    }

    pub fn compact(&mut self, data: &Data) -> io::Result<()> {
        self.healthy()?;
        self.poisoned = true;
        (self.log, self.len) = replace(&*self.fs, self.sequence, data)?;
        self.poisoned = false;
        Ok(())
    }
}

pub(crate) fn poisoned() -> io::Error {
    io::Error::other("store poisoned by I/O failure; close and reopen")
}
