//! Atomic write batches in an append-only, checksummed journal.
//! Single-process ownership is enforced by an advisory OS lock. Unix only.
//! A failed write/sync poisons the handle: reopen to determine recovered state.
mod codec;

use codec::{crc32c, frame, invalid, Cursor, HEADER, MAGIC, MAX_FRAME};
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};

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
    dir: PathBuf,
    _lock: File,
    log: File,
    data: BTreeMap<Vec<u8>, Vec<u8>>,
    sequence: u64,
    recovered_tail_bytes: u64,
    poisoned: bool,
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
        let dir = directory.as_ref().to_path_buf();
        // Requiring an existing directory avoids pretending we fsynced newly
        // created ancestor directories. The caller owns directory provisioning.
        if !dir.is_dir() {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "create the store directory first",
            ));
        }
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(dir.join("LOCK"))?;
        unsafe extern "C" {
            fn flock(
                fd: std::os::raw::c_int,
                operation: std::os::raw::c_int,
            ) -> std::os::raw::c_int;
        }
        // SAFETY: lock owns a live descriptor. LOCK_EX|LOCK_NB are 2|4 on the
        // supported Linux/macOS targets. Dropping File releases the kernel lock.
        if unsafe { flock(lock.as_raw_fd(), 2 | 4) } != 0 {
            return Err(io::Error::last_os_error());
        }
        let path = dir.join("journal");
        let fresh = !path.exists();
        let mut log = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)?;
        if fresh {
            log.write_all(MAGIC)?;
            log.sync_all()?;
            File::open(&dir)?.sync_all()?;
        }
        let mut magic = [0u8; 8];
        let length = log.metadata()?.len();
        // Only a prefix of the magic is recoverable during first creation.
        // A corrupt full header fails closed.
        if length < MAGIC.len() as u64 {
            let mut partial = Vec::new();
            log.read_to_end(&mut partial)?;
            if !MAGIC.starts_with(&partial) {
                return Err(invalid("invalid partial journal header"));
            }
            log.seek(SeekFrom::Start(0))?;
            log.write_all(MAGIC)?;
            log.sync_all()?;
            File::open(&dir)?.sync_all()?;
        }
        log.seek(SeekFrom::Start(0))?;
        log.read_exact(&mut magic)?;
        if &magic != MAGIC {
            return Err(invalid("unsupported journal format"));
        }
        let length = log.metadata()?.len();
        let mut offset = 8u64;
        let mut sequence = None;
        let mut data = BTreeMap::new();
        while offset < length {
            if length - offset < HEADER as u64 {
                break;
            }
            let mut header = [0u8; HEADER];
            log.read_exact(&mut header)?;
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
            log.read_exact(&mut payload)?;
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
            log.sync_all()?;
        }
        log.seek(SeekFrom::End(0))?;
        Ok(Self {
            dir,
            _lock: lock,
            log,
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
        self.log.write_all(&bytes)?;
        self.log.sync_all()?;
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
            log_bytes: self.log.metadata()?.len(),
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
        let path = self.dir.join("journal.compacting");
        self.poisoned = true;
        let mut replacement = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&path)?;
        replacement.write_all(MAGIC)?;
        replacement.write_all(&bytes)?;
        replacement.sync_all()?;
        fs::rename(&path, self.dir.join("journal"))?;
        File::open(&self.dir)?.sync_all()?;
        self.log = replacement;
        self.poisoned = false;
        Ok(())
    }
}
