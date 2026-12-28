//! One file of the log.
//!
//! A segment starts with a 20-byte header (magic, version, flags, id, checksum)
//! followed by records. Only the newest segment is ever written to; all others
//! are immutable, which is what makes lock-free reads and background compaction
//! simple.

use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{self, BufReader, Read, Seek, SeekFrom};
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
    /// Whether this is the output of a compaction, which makes every segment
    /// with a lower id obsolete.
    pub compacted: bool,
    path: PathBuf,
    file: File,
    /// Lets tests simulate a failing disk.
    #[cfg(test)]
    pub fail_sync: std::sync::atomic::AtomicBool,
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
    pub fn create(dir: &Path, id: u64) -> Result<Segment> {
        Builder::new(dir, id, false)?.publish()
    }

    pub fn open(path: PathBuf, id: u64) -> Result<Segment> {
        let file = OpenOptions::new().read(true).write(true).open(&path)?;
        let mut header = Vec::new();
        (&file).take(HEADER_LEN).read_to_end(&mut header)?;
        let compacted = header == encode_header(id, true);
        let segment = Segment {
            id,
            compacted,
            path,
            file,
            #[cfg(test)]
            fail_sync: Default::default(),
        };
        if !compacted && header != encode_header(id, false) {
            return Err(segment.corrupt(0, "not a valid segment header"));
        }
        Ok(segment)
    }

    pub fn delete(&self) -> io::Result<()> {
        fs::remove_file(&self.path)
    }

    pub fn len(&self) -> io::Result<u64> {
        Ok(self.file.metadata()?.len())
    }

    pub fn write_at(&self, bytes: &[u8], offset: u64) -> io::Result<()> {
        self.file.write_all_at(bytes, offset)
    }

    pub fn sync(&self) -> io::Result<()> {
        #[cfg(test)]
        if self.fail_sync.load(std::sync::atomic::Ordering::Relaxed) {
            return Err(io::Error::other("injected fsync failure"));
        }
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

    /// Calls `visit` with every record from `start` on, up to the first bad one.
    pub fn scan(
        &self,
        start: u64,
        mut visit: impl FnMut(u64, Record<'_>) -> Result<()>,
    ) -> Result<Scan> {
        let file_len = self.len()?;
        let mut reader = BufReader::with_capacity(256 * 1024, &self.file);
        reader.seek(SeekFrom::Start(start))?;
        let mut offset = start;
        let mut buf = Vec::new();
        while offset < file_len {
            let damage = match read_record(&mut reader, &mut buf, file_len - offset)? {
                Ok(()) => match record::decode(&buf, self.position(offset)) {
                    Ok(record) => {
                        visit(offset, record)?;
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

/// Writes a segment that nobody can see until it is complete.
///
/// The file only gets its real name in [`publish`](Self::publish), once all of
/// it is safely on disk. A crash before that leaves a `.tmp` file, which the
/// next start removes.
pub struct Builder {
    dir: PathBuf,
    tmp: PathBuf,
    segment: Segment,
    buf: Vec<u8>,
    /// Bytes already written to the file. `buf` goes after them.
    written: u64,
}

impl Builder {
    const BUFFER: usize = 1024 * 1024;

    pub fn new(dir: &Path, id: u64, compacted: bool) -> Result<Builder> {
        let path = dir.join(format!("{id:010}.{EXTENSION}"));
        let tmp = path.with_extension(TMP_EXTENSION);
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&tmp)?;
        Ok(Builder {
            dir: dir.into(),
            tmp,
            segment: Segment {
                id,
                compacted,
                path,
                file,
                #[cfg(test)]
                fail_sync: Default::default(),
            },
            buf: encode_header(id, compacted).to_vec(),
            written: 0,
        })
    }

    /// Appends a record and returns its offset.
    pub fn append(&mut self, key: &[u8], value: Option<&[u8]>) -> Result<u64> {
        if self.buf.len() >= Self::BUFFER {
            self.flush()?;
        }
        let offset = self.len();
        let at = self.segment.position(offset);
        record::encode(&mut self.buf, at, key, value);
        Ok(offset)
    }

    pub fn len(&self) -> u64 {
        self.written + self.buf.len() as u64
    }

    fn flush(&mut self) -> Result<()> {
        self.segment.write_at(&self.buf, self.written)?;
        self.written += self.buf.len() as u64;
        self.buf.clear();
        Ok(())
    }

    /// Makes the segment durable and gives it its real name, atomically
    /// replacing any previous segment with the same id.
    pub fn publish(mut self) -> Result<Segment> {
        self.flush()?;
        self.segment.sync()?;
        fs::rename(&self.tmp, &self.segment.path)?;
        File::open(&self.dir)?.sync_all()?; // makes the rename itself durable
        Ok(self.segment)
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

fn encode_header(id: u64, compacted: bool) -> [u8; HEADER_LEN as usize] {
    let mut header = [0; HEADER_LEN as usize];
    header[..4].copy_from_slice(MAGIC);
    header[4] = VERSION;
    header[5] = u8::from(compacted);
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

/// Two processes appending to the same log would destroy it. The operating
/// system releases this lock when we exit, even after a crash.
pub fn lock_dir(dir: &Path) -> Result<File> {
    let file = File::create(dir.join("LOCK"))?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(TryLockError::WouldBlock) => Err(Error::Locked { dir: dir.into() }),
        Err(TryLockError::Error(error)) => Err(error.into()),
    }
}
