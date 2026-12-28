//! The storage engine: an append-only log plus an in-memory index.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::fs::{self, File, TryLockError};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard};

use crate::record::{self, MAX_KEY_LEN, MAX_VALUE_LEN};
use crate::segment::{self, Segment};
use crate::{Error, Result};

/// When writes are forced from the operating system's cache to the disk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncPolicy {
    /// Before a write returns. Nothing acknowledged is lost in a power cut.
    Always,
    /// Whenever the operating system decides. Survives a crash of the process,
    /// but a power cut can lose the most recent writes.
    Never,
}

#[derive(Debug, Clone)]
pub struct Options {
    pub sync: SyncPolicy,
    /// Start a new segment once the current one reaches this size.
    pub max_segment_bytes: u64,
}

impl Default for Options {
    fn default() -> Self {
        Options {
            sync: SyncPolicy::Always,
            max_segment_bytes: 64 * 1024 * 1024,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Stats {
    pub keys: usize,
    pub segments: usize,
    /// Bytes used by the current version of every key.
    pub live_bytes: u64,
    /// Size of the whole log, overwritten and deleted data included.
    pub total_bytes: u64,
}

/// A key-value store in a directory. All methods can be called from any thread.
pub struct Store {
    dir: PathBuf,
    options: Options,
    /// Lock order: `writer` before `state`.
    writer: Mutex<Writer>,
    state: RwLock<State>,
    /// Holds the lock on the directory until the store is dropped.
    _lock: File,
}

struct Writer {
    active: Arc<Segment>,
    /// Where the next record goes in `active`.
    offset: u64,
    /// Reused between writes to avoid allocating.
    buf: Vec<u8>,
    /// Set when an fsync failed. The kernel may have dropped the unwritten
    /// pages, so a later fsync could succeed without the data being there.
    poisoned: bool,
}

/// What readers need. Kept separate from [`Writer`] so that reads never wait
/// for disk writes.
#[derive(Default)]
struct State {
    index: HashMap<Box<[u8]>, Location>,
    segments: BTreeMap<u64, Arc<Segment>>,
    live_bytes: u64,
    total_bytes: u64,
}

/// Where the current version of a key is stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Location {
    segment: u64,
    offset: u64,
    len: u32,
}

impl State {
    /// Records that `key` now lives at `location`, or is gone.
    fn apply(&mut self, key: &[u8], location: Option<Location>) {
        let old = match location {
            Some(new) => {
                self.live_bytes += u64::from(new.len);
                match self.index.get_mut(key) {
                    Some(slot) => Some(std::mem::replace(slot, new)),
                    None => self.index.insert(key.into(), new),
                }
            }
            None => self.index.remove(key),
        };
        self.live_bytes -= old.map_or(0, |old| u64::from(old.len));
    }
}

impl Store {
    /// Opens the store in `dir`, creating it if needed.
    pub fn open(dir: impl AsRef<Path>) -> Result<Store> {
        Store::open_with(dir, Options::default())
    }

    pub fn open_with(dir: impl AsRef<Path>, options: Options) -> Result<Store> {
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)?;
        let lock = lock_dir(&dir)?;
        let (state, active, offset) = recover(&dir)?;
        Ok(Store {
            dir,
            options,
            writer: Mutex::new(Writer {
                active,
                offset,
                buf: Vec::new(),
                poisoned: false,
            }),
            state: RwLock::new(state),
            _lock: lock,
        })
    }

    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let (segment, location) = {
            let state = self.read_state();
            let Some(&location) = state.index.get(key) else {
                return Ok(None);
            };
            (Arc::clone(&state.segments[&location.segment]), location)
        };
        // The lock is released before touching the disk.
        segment.read_value(location.offset, location.len).map(Some)
    }

    pub fn set(&self, key: &[u8], value: &[u8]) -> Result<()> {
        check_sizes(key, value)?;
        let mut writer = self.lock_writer()?;
        self.append(&mut writer, key, Some(value))
    }

    /// Removes a key. Returns whether it existed.
    pub fn delete(&self, key: &[u8]) -> Result<bool> {
        let mut writer = self.lock_writer()?;
        if !self.read_state().index.contains_key(key) {
            return Ok(false);
        }
        self.append(&mut writer, key, None)?;
        Ok(true)
    }

    /// Number of keys.
    pub fn len(&self) -> usize {
        self.read_state().index.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn stats(&self) -> Stats {
        let state = self.read_state();
        Stats {
            keys: state.index.len(),
            segments: state.segments.len(),
            live_bytes: state.live_bytes,
            total_bytes: state.total_bytes,
        }
    }

    fn append(&self, writer: &mut Writer, key: &[u8], value: Option<&[u8]>) -> Result<()> {
        let len = record::encoded_len(key, value) as u64;
        let has_records = writer.offset > segment::HEADER_LEN;
        if has_records && writer.offset + len > self.options.max_segment_bytes {
            self.rotate(writer)?;
        }

        let offset = writer.offset;
        writer.buf.clear();
        let at = writer.active.position(offset);
        record::encode(&mut writer.buf, at, key, value);
        // If this fails halfway, `offset` stays put: the next write overwrites
        // the partial record, and recovery would discard it as a torn tail.
        writer.active.write_at(&writer.buf, offset)?;
        if self.options.sync == SyncPolicy::Always {
            sync(writer)?;
        }
        writer.offset += len;

        let location = value.map(|_| Location {
            segment: writer.active.id,
            offset,
            len: len as u32,
        });
        let mut state = self.write_state();
        state.total_bytes += len;
        state.apply(key, location);
        Ok(())
    }

    /// Seals the active segment and starts a new one.
    fn rotate(&self, writer: &mut Writer) -> Result<()> {
        // Whatever the policy, a sealed segment is complete on disk. That is why
        // recovery may treat damage anywhere but in the newest one as corruption.
        sync(writer)?;
        let next = Arc::new(Segment::create(&self.dir, writer.active.id + 1)?);
        let mut state = self.write_state();
        state.segments.insert(next.id, Arc::clone(&next));
        state.total_bytes += segment::HEADER_LEN;
        writer.active = next;
        writer.offset = segment::HEADER_LEN;
        Ok(())
    }

    // Our own code doesn't panic while holding a lock, and every update to the
    // shared state is complete before its lock is released.

    fn lock_writer(&self) -> Result<MutexGuard<'_, Writer>> {
        let writer = self.writer.lock().expect("writer lock");
        if writer.poisoned {
            return Err(Error::Poisoned);
        }
        Ok(writer)
    }

    fn read_state(&self) -> RwLockReadGuard<'_, State> {
        self.state.read().expect("state lock")
    }

    fn write_state(&self) -> RwLockWriteGuard<'_, State> {
        self.state.write().expect("state lock")
    }
}

impl fmt::Debug for Store {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Store")
            .field("dir", &self.dir)
            .field("options", &self.options)
            .finish_non_exhaustive()
    }
}

fn sync(writer: &mut Writer) -> Result<()> {
    writer
        .active
        .sync()
        .inspect_err(|_| writer.poisoned = true)?;
    Ok(())
}

fn check_sizes(key: &[u8], value: &[u8]) -> Result<()> {
    if key.is_empty() {
        return Err(Error::EmptyKey);
    }
    if key.len() > MAX_KEY_LEN {
        return Err(Error::KeyTooLarge {
            len: key.len(),
            max: MAX_KEY_LEN,
        });
    }
    if value.len() > MAX_VALUE_LEN {
        return Err(Error::ValueTooLarge {
            len: value.len(),
            max: MAX_VALUE_LEN,
        });
    }
    Ok(())
}

/// Two processes appending to the same log would destroy it. The operating
/// system releases this lock when we exit, even after a crash.
fn lock_dir(dir: &Path) -> Result<File> {
    let file = File::create(dir.join("LOCK"))?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(TryLockError::WouldBlock) => Err(Error::Locked { dir: dir.into() }),
        Err(TryLockError::Error(error)) => Err(error.into()),
    }
}

/// Rebuilds the index by replaying the log. Returns the state, the segment to
/// append to, and the offset to continue at.
fn recover(dir: &Path) -> Result<(State, Arc<Segment>, u64)> {
    let mut segments = Vec::new();
    for (id, path) in segment::list(dir)? {
        segments.push(Arc::new(Segment::open(path, id)?));
    }
    if segments.is_empty() {
        segments.push(Arc::new(Segment::create(dir, 1)?));
    }
    check_none_missing(&segments)?;

    let mut state = State::default();
    let mut end = 0;
    for (i, segment) in segments.iter().enumerate() {
        let scan = segment.scan(|offset, record| {
            let location = record.value.map(|_| Location {
                segment: segment.id,
                offset,
                len: record::encoded_len(record.key, record.value) as u32,
            });
            state.apply(record.key, location);
        })?;
        if let Some(reason) = scan.damage {
            // A crash can only cut off the end of the newest segment. Anything
            // else means data that was safely stored has been damaged since.
            let newest = i == segments.len() - 1;
            if !newest || segment.next_valid_record(scan.end)?.is_some() {
                return Err(segment.corrupt(scan.end, reason));
            }
            segment.truncate(scan.end)?;
        }
        end = scan.end;
        state.total_bytes += scan.end;
        state.segments.insert(segment.id, Arc::clone(segment));
    }
    let active = segments.pop().expect("there is always a segment");
    Ok((state, active, end))
}

fn check_none_missing(segments: &[Arc<Segment>]) -> Result<()> {
    for (expected, segment) in (1..).zip(segments) {
        if segment.id != expected {
            return Err(segment.corrupt(0, format!("segment {expected} is missing")));
        }
    }
    Ok(())
}
