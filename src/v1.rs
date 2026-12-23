//! Read-only support for version 1 journals. `Journal::open` replays one with
//! this module, then replaces it with a version 2 snapshot.
use crate::codec::{crc32c, decode_ops, invalid, MAGIC_V1, MAX_PAYLOAD};
use crate::journal::{apply, Reader, Recovered};
use std::io;

const HEADER: u64 = 12;

/// Payload length and checksum, if the length and its complement agree.
fn header(bytes: &[u8]) -> Option<(usize, u32)> {
    let word = |at: usize| u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap());
    let n = word(0);
    (n == !word(4) && (12..=MAX_PAYLOAD as u32).contains(&n)).then_some((n as usize, word(8)))
}

pub fn replay(reader: &mut Reader) -> io::Result<Recovered> {
    let len = reader.len();
    let mut out = Recovered::default();
    // A shorter file is an interrupted creation; nothing was acknowledged.
    let mut offset = (MAGIC_V1.len() as u64).min(len);
    let mut previous = None;
    while len - offset >= HEADER {
        let (n, crc) = header(reader.at(offset, HEADER as usize)?)
            .ok_or_else(|| invalid("corrupt frame header"))?;
        if n as u64 > len - offset - HEADER {
            break;
        }
        let payload = reader.at(offset + HEADER, n)?;
        if crc32c(payload) != crc {
            return Err(invalid("checksum mismatch"));
        }
        let sequence = u64::from_le_bytes(payload[..8].try_into().unwrap());
        if previous.is_some_and(|p: u64| p.checked_add(1) != Some(sequence)) {
            return Err(invalid("sequence discontinuity"));
        }
        apply(&mut out.data, decode_ops(&payload[8..])?);
        previous = Some(sequence);
        offset += HEADER + n as u64;
    }
    out.sequence = previous.unwrap_or(0);
    out.end = offset;
    // The version 1 checksum does not cover the length, so damage that enlarges
    // a length looks like an incomplete append. A real one has nothing after it.
    for at in offset + 1..len.saturating_sub(HEADER) {
        let Some((n, crc)) = header(reader.at(at, HEADER as usize)?) else {
            continue;
        };
        if n as u64 <= len - at - HEADER {
            let payload = reader.at(at + HEADER, n)?;
            let sequence = u64::from_le_bytes(payload[..8].try_into().unwrap());
            if sequence > out.sequence
                && crc32c(payload) == crc
                && decode_ops(&payload[8..]).is_ok()
            {
                return Err(invalid("damaged frame before intact data"));
            }
        }
    }
    Ok(out)
}
