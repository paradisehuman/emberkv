//! One file of the log.
//!
//! A segment starts with a 20-byte header (magic, version, flags, id, checksum)
//! followed by records. Only the newest segment is ever written to; all others
//! are immutable, which is what makes lock-free reads and background compaction
//! simple.

use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, Read, Seek, SeekFrom, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

use crate::record::{self, Header, Invalid, Position, Record};
use crate::{Error, Result};

pub const HEADER_LEN: u64 = 20;
const MAGIC: &[u8; 4] = b"EMBR";
const VERSION: u8 = 1;
const EXTENSION: &str = "log";
const TMP_EXTENSION: &str = "tmp";

#[derive(Debug)]
pub struct Segment {
    pub id: u64,
    path: PathBuf,
    file: File,
}

/// Result of reading a segment from start to end.
pub struct Scan {
    /// Where the last valid record ends.
    pub end: u64,
    /// What is wrong with the bytes at `end`, if there are any.
    pub damage: Option<Invalid>,
}

impl Segment {
    /// Creates an empty segment.
    ///
    /// The file only gets its real name once the header is safely on disk, so a
    /// crash can't leave a segment behind without a valid header.
    pub fn create(dir: &Path, id: u64) -> Result<Segment> {
        let path = dir.join(format!("{id:010}.{EXTENSION}"));
        let tmp = path.with_extension(TMP_EXTENSION);
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&tmp)?;
        file.write_all(&encode_header(id))?;
        file.sync_data()?;
        fs::rename(&tmp, &path)?;
        sync_dir(dir)?;
        Ok(Segment { id, path, file })
    }

    pub fn open(path: PathBuf, id: u64) -> Result<Segment> {
        let file = OpenOptions::new().read(true).write(true).open(&path)?;
        let mut header = Vec::new();
        (&file).take(HEADER_LEN).read_to_end(&mut header)?;
        let segment = Segment { id, path, file };
        if header != encode_header(id) {
            return Err(segment.corrupt(0, "not a valid segment header"));
        }
        Ok(segment)
    }

    pub fn len(&self) -> io::Result<u64> {
        Ok(self.file.metadata()?.len())
    }

    pub fn write_at(&self, bytes: &[u8], offset: u64) -> io::Result<()> {
        self.file.write_all_at(bytes, offset)
    }

    pub fn sync(&self) -> io::Result<()> {
        self.file.sync_data()
    }

    pub fn truncate(&self, len: u64) -> io::Result<()> {
        self.file.set_len(len)?;
        self.file.sync_data()
    }

    /// Reads and verifies one record, returning its value.
    pub fn read_value(&self, offset: u64, len: u32) -> Result<Vec<u8>> {
        // A positioned read doesn't move a shared cursor, so any number of
        // threads can read the same file without a lock.
        let mut buf = vec![0; len as usize];
        self.file.read_exact_at(&mut buf, offset)?;
        let at = self.position(offset);
        let value_len = match record::decode(&buf, at) {
            Ok(Record {
                value: Some(value), ..
            }) => value.len(),
            Ok(_) => return Err(self.corrupt(offset, "expected a value, found a deletion")),
            Err(reason) => return Err(self.corrupt(offset, reason)),
        };
        // The value is the end of the record: reuse the buffer for it.
        buf.drain(..buf.len() - value_len);
        Ok(buf)
    }

    /// Calls `visit` with every valid record, stopping at the first bad one.
    pub fn scan(&self, mut visit: impl FnMut(u64, Record<'_>)) -> Result<Scan> {
        let file_len = self.len()?;
        let mut reader = BufReader::with_capacity(256 * 1024, &self.file);
        reader.seek(SeekFrom::Start(HEADER_LEN))?;
        let mut offset = HEADER_LEN;
        let mut buf = Vec::new();
        while offset < file_len {
            let damage = match read_record(&mut reader, &mut buf, file_len - offset)? {
                Ok(()) => match record::decode(&buf, self.position(offset)) {
                    Ok(record) => {
                        visit(offset, record);
                        offset += buf.len() as u64;
                        continue;
                    }
                    Err(invalid) => invalid,
                },
                Err(invalid) => invalid,
            };
            return Ok(Scan {
                end: offset,
                damage: Some(damage),
            });
        }
        Ok(Scan {
            end: offset,
            damage: None,
        })
    }

    /// Finds the first valid record that starts after `offset`.
    ///
    /// Record checksums include their position, so a hit is a record that really
    /// was written here and not a lookalike inside some value.
    pub fn next_valid_record(&self, offset: u64) -> Result<Option<u64>> {
        let mut rest = vec![0; (self.len()? - offset) as usize];
        self.file.read_exact_at(&mut rest, offset)?;
        Ok((1..rest.len())
            .find(|&i| record::decode(&rest[i..], self.position(offset + i as u64)).is_ok())
            .map(|i| offset + i as u64))
    }

    pub fn position(&self, offset: u64) -> Position {
        Position {
            segment: self.id,
            offset,
        }
    }

    pub fn corrupt(&self, offset: u64, reason: impl ToString) -> Error {
        Error::Corrupt {
            path: self.path.clone(),
            offset,
            reason: reason.to_string(),
        }
    }
}

/// Reads one record into `buf`, given that `remaining` bytes are left.
fn read_record(
    reader: &mut impl Read,
    buf: &mut Vec<u8>,
    remaining: u64,
) -> io::Result<std::result::Result<(), Invalid>> {
    if remaining < record::HEADER_LEN as u64 {
        return Ok(Err(Invalid::Truncated));
    }
    buf.resize(record::HEADER_LEN, 0);
    reader.read_exact(buf)?;
    let len = match Header::parse(buf) {
        Ok(header) => header.record_len(),
        Err(invalid) => return Ok(Err(invalid)),
    };
    if remaining < len as u64 {
        return Ok(Err(Invalid::Truncated));
    }
    buf.resize(len, 0);
    reader.read_exact(&mut buf[record::HEADER_LEN..])?;
    Ok(Ok(()))
}

fn encode_header(id: u64) -> [u8; HEADER_LEN as usize] {
    let mut header = [0; HEADER_LEN as usize];
    header[..4].copy_from_slice(MAGIC);
    header[4] = VERSION;
    header[8..16].copy_from_slice(&id.to_le_bytes());
    let crc = crc32fast::hash(&header[..16]);
    header[16..].copy_from_slice(&crc.to_le_bytes());
    header
}

/// Lists the segments in `dir`, oldest first, and removes files that a crash
/// left half-written.
pub fn list(dir: &Path) -> Result<Vec<(u64, PathBuf)>> {
    let mut found = Vec::new();
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        let Some(id) = path
            .file_stem()
            .and_then(|stem| stem.to_str())
            .and_then(|stem| stem.parse().ok())
        else {
            continue;
        };
        match path.extension().and_then(|ext| ext.to_str()) {
            Some(EXTENSION) => found.push((id, path)),
            Some(TMP_EXTENSION) => fs::remove_file(path)?,
            _ => {}
        }
    }
    found.sort();
    Ok(found)
}

/// Makes renames and deletions in `dir` durable.
pub fn sync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}
