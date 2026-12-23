//! Atomic write batches in an append-only, checksummed journal.
//! Single-process ownership is enforced by an advisory OS lock. Unix only.
//! A failed write/sync poisons the handle: reopen to determine recovered state.
mod codec;
mod fs;
#[cfg(test)]
#[allow(dead_code)]
mod sim;

use codec::{crc32c, frame, invalid, Cursor, HEADER, MAGIC, MAX_FRAME};
use fs::{Fs, LogFile, RealFs};
use std::collections::BTreeMap;
use std::io;
use std::path::Path;
use std::sync::Arc;

#[cfg(not(unix))]
compile_error!("strata-journal currently supports Unix filesystems only");

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Mutation {
    Put(Vec<u8>, Vec<u8>),
    Delete(Vec<u8>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Stats {
    pub sequence: u64,
    pub keys: usize,
    pub log_bytes: u64,
    pub recovered_tail_bytes: u64,
}

pub struct Store {
    fs: Arc<dyn Fs>,
    log: Box<dyn LogFile>,
    log_len: u64,
    data: BTreeMap<Vec<u8>, Vec<u8>>,
    sequence: u64,
    recovered_tail_bytes: u64,
    poisoned: bool,
    // Last field: ownership is released only after the log is closed.
    _lock: Box<dyn Send + Sync>,
}

fn write_all(file: &dyn LogFile, mut bytes: &[u8], mut offset: u64) -> io::Result<()> {
    while !bytes.is_empty() {
        let n = file.write_at(bytes, offset)?;
        if n == 0 {
            return Err(io::ErrorKind::WriteZero.into());
        }
        bytes = &bytes[n..];
        offset += n as u64;
    }
    Ok(())
}

fn read_exact(file: &dyn LogFile, mut bytes: &mut [u8], mut offset: u64) -> io::Result<()> {
    while !bytes.is_empty() {
        let n = file.read_at(bytes, offset)?;
        if n == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        bytes = &mut bytes[n..];
        offset += n as u64;
    }
    Ok(())
}

fn encode(sequence: u64, operations: &[Mutation]) -> io::Result<Vec<u8>> {
    let mut size = 12usize;
    for op in operations {
        let (key, value): (&[u8], &[u8]) = match op {
            Mutation::Put(k, v) => (k, v),
            Mutation::Delete(k) => (k, &[]),
        };
        if key.is_empty() || key.len() > 65536 {
            return Err(invalid("key length must be 1..65536"));
        }
        size = size
            .checked_add(9)
            .and_then(|n| n.checked_add(key.len()))
            .and_then(|n| n.checked_add(value.len()))
            .ok_or_else(|| invalid("batch too large"))?;
        if size > MAX_FRAME {
            return Err(invalid("batch exceeds 16 MiB"));
        }
    }
    let count = u32::try_from(operations.len()).map_err(|_| invalid("too many operations"))?;
    let mut bytes = Vec::with_capacity(size);
    bytes.extend_from_slice(&sequence.to_le_bytes());
    bytes.extend_from_slice(&count.to_le_bytes());
    for op in operations {
        let (tag, key, value): (u8, &[u8], &[u8]) = match op {
            Mutation::Put(k, v) => (1, k, v),
            Mutation::Delete(k) => (2, k, &[]),
        };
        bytes.push(tag);
        bytes.extend_from_slice(&(key.len() as u32).to_le_bytes());
        bytes.extend_from_slice(&(value.len() as u32).to_le_bytes());
        bytes.extend_from_slice(key);
        bytes.extend_from_slice(value);
    }
    frame(&bytes)
}

fn decode(payload: &[u8]) -> io::Result<(u64, Vec<Mutation>)> {
    let mut c = Cursor::new(payload);
    let sequence = c.u64()?;
    let count = c.u32()? as usize;
    if count > payload.len() / 10 {
        return Err(invalid("invalid operation count"));
    }
    let mut ops = Vec::with_capacity(count);
    for _ in 0..count {
        let tag = c.take(1)?[0];
        let key_len = c.u32()? as usize;
        let value_len = c.u32()? as usize;
        if key_len == 0 || key_len > 65536 {
            return Err(invalid("invalid key length"));
        }
        let key = c.take(key_len)?.to_vec();
        let value = c.take(value_len)?.to_vec();
        ops.push(match tag {
            1 => Mutation::Put(key, value),
            2 if value_len == 0 => Mutation::Delete(key),
            _ => return Err(invalid("invalid operation tag or tombstone")),
        });
    }
    if !c.done() {
        return Err(invalid("trailing payload bytes"));
    }
    Ok((sequence, ops))
}

fn apply(data: &mut BTreeMap<Vec<u8>, Vec<u8>>, ops: Vec<Mutation>) {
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

impl Store {
    pub fn open(directory: impl AsRef<Path>) -> io::Result<Self> {
        Self::open_on(Arc::new(RealFs::new(directory.as_ref())?))
    }

    pub(crate) fn open_on(fs: Arc<dyn Fs>) -> io::Result<Self> {
        let lock = fs.lock()?;
        let log = match fs.open("journal")? {
            Some(log) => log,
            None => {
                let log = fs.create("journal")?;
                write_all(&*log, MAGIC, 0)?;
                log.sync()?;
                fs.sync_dir()?;
                log
            }
        };
        let mut magic = [0u8; 8];
        let length = log.len()?;
        // Only a prefix of the magic is recoverable during first creation.
        // A corrupt full header fails closed.
        if length < MAGIC.len() as u64 {
            let mut partial = vec![0; length as usize];
            read_exact(&*log, &mut partial, 0)?;
            if !MAGIC.starts_with(&partial) {
                return Err(invalid("invalid partial journal header"));
            }
            write_all(&*log, MAGIC, 0)?;
            log.sync()?;
            fs.sync_dir()?;
        }
        read_exact(&*log, &mut magic, 0)?;
        if &magic != MAGIC {
            return Err(invalid("unsupported journal format"));
        }
        let length = log.len()?;
        let mut offset = 8u64;
        let mut sequence = None;
        let mut data = BTreeMap::new();
        while offset < length {
            if length - offset < HEADER as u64 {
                break;
            }
            let mut header = [0u8; HEADER];
            read_exact(&*log, &mut header, offset)?;
            let n = u32::from_le_bytes(header[0..4].try_into().unwrap());
            let complement = u32::from_le_bytes(header[4..8].try_into().unwrap());
            let crc = u32::from_le_bytes(header[8..12].try_into().unwrap());
            if n != !complement || n as usize > MAX_FRAME || n < 12 {
                return Err(invalid("corrupt frame header"));
            }
            let end = offset + HEADER as u64 + u64::from(n);
            if end > length {
                break;
            }
            let mut payload = vec![0; n as usize];
            read_exact(&*log, &mut payload, offset + HEADER as u64)?;
            if crc32c(&payload) != crc {
                return Err(invalid("checksum mismatch"));
            }
            let (seq, ops) = decode(&payload)?;
            if let Some(previous) = sequence {
                if Some(seq) != u64::checked_add(previous, 1) {
                    return Err(invalid("sequence discontinuity"));
                }
            }
            sequence = Some(seq);
            apply(&mut data, ops);
            offset = end;
        }
        let recovered_tail_bytes = length - offset;
        if recovered_tail_bytes != 0 {
            log.set_len(offset)?;
            log.sync()?;
        }
        Ok(Self {
            fs,
            _lock: lock,
            log,
            log_len: offset,
            data,
            sequence: sequence.unwrap_or(0),
            recovered_tail_bytes,
            poisoned: false,
        })
    }

    fn healthy(&self) -> io::Result<()> {
        if self.poisoned {
            Err(io::Error::other(
                "store poisoned by I/O failure; close and reopen",
            ))
        } else {
            Ok(())
        }
    }
    pub fn get(&self, key: &[u8]) -> io::Result<Option<&[u8]>> {
        self.healthy()?;
        Ok(self.data.get(key).map(Vec::as_slice))
    }
    /// Operations are applied in batch order. One fsync is the durability
    /// boundary. An I/O error has an uncertain outcome and poisons this handle.
    pub fn write_batch(&mut self, ops: Vec<Mutation>) -> io::Result<u64> {
        self.healthy()?;
        if ops.is_empty() {
            return Err(invalid("empty batch"));
        }
        let next = self
            .sequence
            .checked_add(1)
            .ok_or_else(|| invalid("sequence exhausted"))?;
        let bytes = encode(next, &ops)?;
        self.poisoned = true;
        write_all(&*self.log, &bytes, self.log_len)?;
        self.log.sync()?;
        self.log_len += bytes.len() as u64;
        apply(&mut self.data, ops);
        self.sequence = next;
        self.poisoned = false;
        Ok(next)
    }
    pub fn stats(&self) -> io::Result<Stats> {
        self.healthy()?;
        Ok(Stats {
            sequence: self.sequence,
            keys: self.data.len(),
            log_bytes: self.log_len,
            recovered_tail_bytes: self.recovered_tail_bytes,
        })
    }
    pub fn scan_prefix(&self, prefix: &[u8], limit: usize) -> io::Result<Vec<(&[u8], &[u8])>> {
        self.healthy()?;
        Ok(self
            .data
            .range(prefix.to_vec()..)
            .take_while(|(key, _)| key.starts_with(prefix))
            .take(limit)
            .map(|(k, v)| (k.as_slice(), v.as_slice()))
            .collect())
    }
    /// Compact to a single snapshot transaction. Bounded by MAX_FRAME; exceeding
    /// this limit returns before changing the live journal. Rename is atomic on
    /// the same local filesystem. Sidecar LOCK survives journal replacement.
    pub fn compact(&mut self) -> io::Result<()> {
        self.healthy()?;
        let ops: Vec<_> = self
            .data
            .iter()
            .map(|(k, v)| Mutation::Put(k.clone(), v.clone()))
            .collect();
        let bytes = encode(self.sequence, &ops)?;
        self.poisoned = true;
        let replacement = match self.fs.open("journal.compacting")? {
            Some(file) => {
                file.set_len(0)?;
                file
            }
            None => self.fs.create("journal.compacting")?,
        };
        write_all(&*replacement, MAGIC, 0)?;
        write_all(&*replacement, &bytes, MAGIC.len() as u64)?;
        replacement.sync()?;
        self.fs.rename("journal.compacting", "journal")?;
        self.fs.sync_dir()?;
        self.log = replacement;
        self.log_len = (MAGIC.len() + bytes.len()) as u64;
        self.poisoned = false;
        Ok(())
    }

    // The simulator drives the same entry point before and after group commit.
    #[cfg(test)]
    pub(crate) fn write_batches(&mut self, batches: Vec<Vec<Mutation>>) -> io::Result<()> {
        for ops in batches {
            self.write_batch(ops)?;
        }
        Ok(())
    }
}
