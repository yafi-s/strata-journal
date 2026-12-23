//! Frame encoding. See docs/DESIGN.md for the format and why each field exists.
use crate::Mutation;
use std::io;

pub const MAGIC_V1: &[u8; 8] = b"STRATA01";
pub const MAGIC: &[u8; 8] = b"STRATA02";
pub const MAX_PAYLOAD: usize = 16 * 1024 * 1024;
pub const HEADER: usize = 44;
pub const TRAILER: [u8; 4] = [0xa5; 4];
pub const SECTOR: u64 = 512;

const MARKER: [u8; 4] = *b"SFRM";
const HEADER_END: [u8; 4] = [0xa5; 4];

pub fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

// CRC32C/Castagnoli, reflected polynomial. Software implementation keeps the
// file format independent of CPU features. The check vector is in codec tests.
const CRC_TABLE: [u32; 256] = {
    let mut table = [0; 256];
    let mut i = 0;
    while i < 256 {
        let mut crc = i as u32;
        let mut bit = 0;
        while bit < 8 {
            crc = (crc >> 1) ^ (0x82f63b78 & 0u32.wrapping_sub(crc & 1));
            bit += 1;
        }
        table[i] = crc;
        i += 1;
    }
    table
};
fn crc_update(crc: u32, bytes: &[u8]) -> u32 {
    bytes.iter().fold(crc, |crc, byte| {
        (crc >> 8) ^ CRC_TABLE[usize::from(crc as u8 ^ byte)]
    })
}
pub fn crc32c(bytes: &[u8]) -> u32 {
    !crc_update(!0, bytes)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// One atomic write batch.
    Batch = 1,
    /// Part of the snapshot that every version 2 journal starts with.
    Snapshot = 2,
    /// Ends the snapshot; the payload is its total key count.
    SnapshotEnd = 3,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Header {
    pub kind: Kind,
    pub payload_len: u32,
    /// All-zero sector pieces that payload plus trailer legitimately contain at
    /// this file offset.
    pub zero_sectors: u32,
    pub sequence: u64,
    /// Offset where the append containing this frame began. Everything before
    /// it was successfully synced before this frame was written.
    pub group_start: u64,
    pub payload_crc: u32,
}

impl Header {
    pub fn encode(&self, offset: u64) -> [u8; HEADER] {
        let mut out = [0; HEADER];
        out[0..4].copy_from_slice(&MARKER);
        out[4..8].copy_from_slice(&(self.kind as u32).to_le_bytes());
        out[8..12].copy_from_slice(&self.payload_len.to_le_bytes());
        out[12..16].copy_from_slice(&self.zero_sectors.to_le_bytes());
        out[16..24].copy_from_slice(&self.sequence.to_le_bytes());
        out[24..32].copy_from_slice(&self.group_start.to_le_bytes());
        out[32..36].copy_from_slice(&self.payload_crc.to_le_bytes());
        let crc = Self::checksum(&out, offset);
        out[36..40].copy_from_slice(&crc.to_le_bytes());
        out[40..44].copy_from_slice(&HEADER_END);
        out
    }
    // Covering the file offset means a copy of a frame somewhere else, such as
    // a journal stored as a value, never parses as a frame of this journal.
    fn checksum(bytes: &[u8], offset: u64) -> u32 {
        !crc_update(crc_update(!0, &bytes[..36]), &offset.to_le_bytes())
    }
    /// `None` when the bytes are not an intact header written at `offset`.
    pub fn decode(bytes: &[u8], offset: u64) -> Option<io::Result<Self>> {
        let word = |at: usize| u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap());
        let long = |at: usize| u64::from_le_bytes(bytes[at..at + 8].try_into().unwrap());
        if bytes[..4] != MARKER
            || bytes[40..44] != HEADER_END
            || word(36) != Self::checksum(bytes, offset)
        {
            return None;
        }
        let kind = match word(4) {
            1 => Kind::Batch,
            2 => Kind::Snapshot,
            3 => Kind::SnapshotEnd,
            _ => return Some(Err(invalid("unknown frame kind"))),
        };
        if word(8) as usize > MAX_PAYLOAD {
            return Some(Err(invalid("frame length out of range")));
        }
        Some(Ok(Self {
            kind,
            payload_len: word(8),
            zero_sectors: word(12),
            sequence: long(16),
            group_start: long(24),
            payload_crc: word(32),
        }))
    }
    pub fn could_start(bytes: &[u8]) -> bool {
        bytes.starts_with(&MARKER)
    }
}

/// Count the 512-byte file sectors whose part inside `bytes` is entirely zero.
pub fn zero_sectors(offset: u64, bytes: &[u8]) -> u32 {
    let first = ((SECTOR - offset % SECTOR) as usize).min(bytes.len());
    let (head, rest) = bytes.split_at(first);
    let zero = |piece: &[u8]| piece.iter().all(|byte| *byte == 0);
    let head = u32::from(!head.is_empty() && zero(head));
    head + rest
        .chunks(SECTOR as usize)
        .filter(|piece| zero(piece))
        .count() as u32
}

/// Append one complete frame to `out`, whose first byte lives at `base`.
pub fn push_frame(
    out: &mut Vec<u8>,
    base: u64,
    group_start: u64,
    kind: Kind,
    sequence: u64,
    payload: &[u8],
    payload_crc: u32,
) {
    let start = out.len();
    let offset = base + start as u64;
    out.resize(start + HEADER, 0);
    out.extend_from_slice(payload);
    out.extend_from_slice(&TRAILER);
    let header = Header {
        kind,
        payload_len: payload.len() as u32,
        zero_sectors: zero_sectors(offset + HEADER as u64, &out[start + HEADER..]),
        sequence,
        group_start,
        payload_crc,
    };
    out[start..start + HEADER].copy_from_slice(&header.encode(offset));
}

/// A validated batch, encoded without its sequence so that concurrent writers
/// can encode and checksum before entering the commit queue.
pub struct Encoded {
    pub ops: Vec<Mutation>,
    pub payload: Vec<u8>,
    pub crc: u32,
}

pub fn put_op(out: &mut Vec<u8>, tag: u8, key: &[u8], value: &[u8]) {
    out.push(tag);
    out.extend_from_slice(&(key.len() as u32).to_le_bytes());
    out.extend_from_slice(&(value.len() as u32).to_le_bytes());
    out.extend_from_slice(key);
    out.extend_from_slice(value);
}

impl Encoded {
    pub fn new(ops: Vec<Mutation>) -> io::Result<Self> {
        if ops.is_empty() {
            return Err(invalid("empty batch"));
        }
        let mut size = 4usize;
        for op in &ops {
            let (key, value) = op.parts();
            if key.is_empty() || key.len() > 65536 {
                return Err(invalid("key length must be 1..65536"));
            }
            size = size
                .checked_add(9 + key.len())
                .and_then(|n| n.checked_add(value.len()))
                .filter(|n| *n <= MAX_PAYLOAD)
                .ok_or_else(|| invalid("batch exceeds 16 MiB"))?;
        }
        let mut payload = Vec::with_capacity(size);
        payload.extend_from_slice(&(ops.len() as u32).to_le_bytes());
        for op in &ops {
            let (key, value) = op.parts();
            put_op(&mut payload, op.tag(), key, value);
        }
        let crc = crc32c(&payload);
        Ok(Self { ops, payload, crc })
    }
}

/// Decode `count:u32` followed by exactly that many operations.
pub fn decode_ops(payload: &[u8]) -> io::Result<Vec<Mutation>> {
    let mut c = Cursor::new(payload);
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
    Ok(ops)
}

struct Cursor<'a> {
    bytes: &'a [u8],
    pos: usize,
}
impl<'a> Cursor<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, pos: 0 }
    }
    fn take(&mut self, size: usize) -> io::Result<&'a [u8]> {
        let end = self
            .pos
            .checked_add(size)
            .ok_or_else(|| invalid("length overflow"))?;
        let slice = self
            .bytes
            .get(self.pos..end)
            .ok_or_else(|| invalid("truncated payload"))?;
        self.pos = end;
        Ok(slice)
    }
    fn u32(&mut self) -> io::Result<u32> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }
    fn done(&self) -> bool {
        self.pos == self.bytes.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn castagnoli_vector() {
        assert_eq!(crc32c(b"123456789"), 0xe3069283);
    }
    #[test]
    fn zero_sector_pieces_follow_file_alignment() {
        assert_eq!(zero_sectors(0, &[0; 1024]), 2);
        assert_eq!(zero_sectors(500, &[0; 1024]), 3);
        let mut bytes = [0; 1024];
        bytes[12] = 1; // first byte of the second sector when starting at 500
        assert_eq!(zero_sectors(500, &bytes), 2);
        assert_eq!(zero_sectors(7, &[]), 0);
    }
    #[test]
    fn header_is_bound_to_its_offset() {
        let header = Header {
            kind: Kind::Batch,
            payload_len: 9,
            zero_sectors: 0,
            sequence: 3,
            group_start: 8,
            payload_crc: 7,
        };
        let bytes = header.encode(100);
        assert_eq!(Header::decode(&bytes, 100).unwrap().unwrap(), header);
        assert!(Header::decode(&bytes, 101).is_none());
    }
}
