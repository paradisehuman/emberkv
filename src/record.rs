//! The on-disk record format.
//!
//! ```text
//! +---------+--------+-----------+-----------+-----+-------+
//! | crc u32 | kind u8| key_len   | value_len | key | value |
//! |         |        | u32       | u32       |     |       |
//! +---------+--------+-----------+-----------+-----+-------+
//! ```
//!
//! Integers are little-endian. The checksum covers everything after itself
//! *plus the record's own position* (segment id and offset), which is not
//! stored. A record is therefore only valid where it was written: a stale disk
//! block, or a value that happens to contain the bytes of another record, can
//! never be mistaken for a real entry.

pub const HEADER_LEN: usize = 13;
pub const MAX_KEY_LEN: usize = 64 * 1024;
pub const MAX_VALUE_LEN: usize = 16 * 1024 * 1024;

const KIND_SET: u8 = 1;
const KIND_DELETE: u8 = 2;

/// Where a record starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Position {
    pub segment: u64,
    pub offset: u64,
}

/// A decoded record, borrowing from the buffer it was read into.
#[derive(Debug, PartialEq, Eq)]
pub struct Record<'a> {
    pub key: &'a [u8],
    /// `None` marks a deletion (a "tombstone").
    pub value: Option<&'a [u8]>,
}

/// Why some bytes are not a valid record.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum Invalid {
    #[error("record is cut short")]
    Truncated,
    #[error("record header is not valid")]
    BadHeader,
    #[error("checksum does not match")]
    BadChecksum,
}

/// The fixed-size part of a record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Header {
    crc: u32,
    kind: u8,
    key_len: u32,
    value_len: u32,
}

impl Header {
    /// Parses the first [`HEADER_LEN`] bytes and rejects impossible lengths, so
    /// that a damaged header can't trigger a huge allocation.
    pub fn parse(bytes: &[u8]) -> Result<Self, Invalid> {
        let bytes = bytes.get(..HEADER_LEN).ok_or(Invalid::Truncated)?;
        let u32_at =
            |i: usize| u32::from_le_bytes([bytes[i], bytes[i + 1], bytes[i + 2], bytes[i + 3]]);
        let header = Header {
            crc: u32_at(0),
            kind: bytes[4],
            key_len: u32_at(5),
            value_len: u32_at(9),
        };
        let value_ok = match header.kind {
            KIND_SET => header.value_len as usize <= MAX_VALUE_LEN,
            KIND_DELETE => header.value_len == 0,
            _ => false,
        };
        if !value_ok || !(1..=MAX_KEY_LEN).contains(&(header.key_len as usize)) {
            return Err(Invalid::BadHeader);
        }
        Ok(header)
    }

    /// Length of the whole record, header included.
    pub fn record_len(&self) -> usize {
        HEADER_LEN + self.key_len as usize + self.value_len as usize
    }
}

/// Total size on disk of a record with this key and value.
pub fn encoded_len(key: &[u8], value: Option<&[u8]>) -> usize {
    HEADER_LEN + key.len() + value.map_or(0, <[u8]>::len)
}

/// Appends an encoded record to `buf`. Lengths must already be within limits.
pub fn encode(buf: &mut Vec<u8>, at: Position, key: &[u8], value: Option<&[u8]>) {
    debug_assert!((1..=MAX_KEY_LEN).contains(&key.len()));
    debug_assert!(value.is_none_or(|v| v.len() <= MAX_VALUE_LEN));

    let start = buf.len();
    buf.reserve(encoded_len(key, value));
    buf.extend_from_slice(&[0; 4]); // checksum, filled in below
    buf.push(if value.is_some() {
        KIND_SET
    } else {
        KIND_DELETE
    });
    buf.extend_from_slice(&(key.len() as u32).to_le_bytes());
    buf.extend_from_slice(&(value.map_or(0, <[u8]>::len) as u32).to_le_bytes());
    buf.extend_from_slice(key);
    buf.extend_from_slice(value.unwrap_or_default());
    let crc = checksum(at, &buf[start + 4..]);
    buf[start..start + 4].copy_from_slice(&crc.to_le_bytes());
}

/// Decodes the record at the start of `bytes`, which may extend past its end.
pub fn decode(bytes: &[u8], at: Position) -> Result<Record<'_>, Invalid> {
    let header = Header::parse(bytes)?;
    let bytes = bytes.get(..header.record_len()).ok_or(Invalid::Truncated)?;
    if checksum(at, &bytes[4..]) != header.crc {
        return Err(Invalid::BadChecksum);
    }
    let (key, value) = bytes[HEADER_LEN..].split_at(header.key_len as usize);
    Ok(Record {
        key,
        value: (header.kind == KIND_SET).then_some(value),
    })
}

fn checksum(at: Position, body: &[u8]) -> u32 {
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&at.segment.to_le_bytes());
    hasher.update(&at.offset.to_le_bytes());
    hasher.update(body);
    hasher.finalize()
}

#[cfg(test)]
mod tests {
    use super::*;

    const AT: Position = Position {
        segment: 3,
        offset: 4096,
    };

    fn encoded(key: &[u8], value: Option<&[u8]>) -> Vec<u8> {
        let mut buf = Vec::new();
        encode(&mut buf, AT, key, value);
        buf
    }

    #[test]
    fn set_round_trips() {
        let buf = encoded(b"lang", Some(b"rust"));
        let record = decode(&buf, AT).unwrap();
        assert_eq!(record.key, b"lang");
        assert_eq!(record.value, Some(&b"rust"[..]));
    }

    #[test]
    fn delete_is_distinct_from_an_empty_value() {
        let delete = encoded(b"k", None);
        let empty = encoded(b"k", Some(b""));
        assert_eq!(decode(&delete, AT).unwrap().value, None);
        assert_eq!(decode(&empty, AT).unwrap().value, Some(&b""[..]));
    }

    /// Pins the byte layout: changing it would make existing files unreadable.
    #[test]
    fn layout_is_stable() {
        let buf = encoded(b"ab", Some(b"xyz"));
        assert_eq!(buf.len(), encoded_len(b"ab", Some(b"xyz")));
        assert_eq!(&buf[4..], b"\x01\x02\0\0\0\x03\0\0\0abxyz");
        let mut covered = Vec::new();
        covered.extend_from_slice(&3u64.to_le_bytes());
        covered.extend_from_slice(&4096u64.to_le_bytes());
        covered.extend_from_slice(&buf[4..]);
        assert_eq!(buf[..4], crc32fast::hash(&covered).to_le_bytes());
    }

    #[test]
    fn every_truncation_is_detected() {
        let buf = encoded(b"key", Some(b"value"));
        for len in 0..buf.len() {
            assert_eq!(decode(&buf[..len], AT), Err(Invalid::Truncated), "{len}");
        }
    }

    #[test]
    fn every_single_bit_flip_is_detected() {
        let good = encoded(b"key", Some(b"value"));
        for bit in 0..good.len() * 8 {
            let mut bad = good.clone();
            bad[bit / 8] ^= 1 << (bit % 8);
            assert!(
                decode(&bad, AT).is_err(),
                "flipping bit {bit} went unnoticed"
            );
        }
    }

    #[test]
    fn a_record_is_only_valid_where_it_was_written() {
        let buf = encoded(b"key", Some(b"value"));
        let elsewhere = Position { offset: 0, ..AT };
        assert_eq!(decode(&buf, elsewhere), Err(Invalid::BadChecksum));
    }

    #[test]
    fn zeroed_space_is_not_a_record() {
        assert_eq!(decode(&[0; 64], AT), Err(Invalid::BadHeader));
    }

    #[test]
    fn absurd_lengths_are_rejected_before_anything_is_allocated() {
        let mut buf = encoded(b"key", Some(b"value"));
        buf[9..13].copy_from_slice(&u32::MAX.to_le_bytes());
        assert_eq!(decode(&buf, AT), Err(Invalid::BadHeader));
    }
}
