//! The storage engine: an append-only log plus an in-memory index.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::fs::{self, File, TryLockError};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::thread::{self, JoinHandle};

use crate::record::{self, MAX_KEY_LEN, MAX_VALUE_LEN};
use crate::segment::{self, Builder, Segment};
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
    /// Compact in a background thread once more than half of the log is garbage.
    pub auto_compact: bool,
}

impl Default for Options {
    fn default() -> Self {
        Options {
            sync: SyncPolicy::Always,
            max_segment_bytes: 64 * 1024 * 1024,
            auto_compact: true,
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
    core: Arc<Core>,
    compactor: Option<JoinHandle<()>>,
}

/// The store itself, shared with the background thread.
struct Core {
    dir: PathBuf,
    options: Options,
    /// Held for the duration of a compaction, so that only one runs at a time.
    /// Lock order: `compaction`, then `writer`, then `state`.
    compaction: Mutex<()>,
    writer: Mutex<Writer>,
    state: RwLock<State>,
    signal: Signal,
    /// Holds the lock on the directory until the store is dropped.
    _lock: File,
}

/// How the background compaction thread is told what to do.
#[derive(Default)]
struct Signal {
    requested: Mutex<bool>,
    changed: Condvar,
    shutdown: AtomicBool,
    last_error: Mutex<Option<String>>,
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
        let auto_compact = options.auto_compact;
        let core = Arc::new(Core {
            dir,
            options,
            compaction: Mutex::new(()),
            writer: Mutex::new(Writer {
                active,
                offset,
                buf: Vec::new(),
                poisoned: false,
            }),
            state: RwLock::new(state),
            signal: Signal::default(),
            _lock: lock,
        });
        let compactor = if auto_compact {
            let core = Arc::clone(&core);
            let thread = thread::Builder::new().name("ember-compact".into());
            Some(thread.spawn(move || core.compact_when_requested())?)
        } else {
            None
        };
        Ok(Store { core, compactor })
    }

    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.core.get(key)
    }

    pub fn set(&self, key: &[u8], value: &[u8]) -> Result<()> {
        check_sizes(key, value)?;
        let mut writer = self.core.lock_writer()?;
        self.core.append(&mut writer, key, Some(value))
    }

    /// Removes a key. Returns whether it existed.
    pub fn delete(&self, key: &[u8]) -> Result<bool> {
        let mut writer = self.core.lock_writer()?;
        if !self.core.read_state().index.contains_key(key) {
            return Ok(false);
        }
        self.core.append(&mut writer, key, None)?;
        Ok(true)
    }

    /// Number of keys.
    pub fn len(&self) -> usize {
        self.core.read_state().index.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn stats(&self) -> Stats {
        let state = self.core.read_state();
        Stats {
            keys: state.index.len(),
            segments: state.segments.len(),
            live_bytes: state.live_bytes,
            total_bytes: state.total_bytes,
        }
    }

    /// Why the most recent background compaction failed, if it did. It is tried
    /// again whenever a segment fills up.
    pub fn compaction_error(&self) -> Option<String> {
        self.core
            .signal
            .last_error
            .lock()
            .expect("signal lock")
            .clone()
    }

    /// Rewrites the log without overwritten and deleted data.
    ///
    /// Other threads can keep reading and writing in the meantime.
    pub fn compact(&self) -> Result<()> {
        let running = self.core.lock_compaction();
        let mut writer = self.core.lock_writer()?;
        if writer.offset > segment::HEADER_LEN {
            self.core.rotate(&mut writer)?;
        }
        drop(writer);
        self.core.merge_sealed_segments(&running)
    }
}

impl Drop for Store {
    fn drop(&mut self) {
        if let Some(compactor) = self.compactor.take() {
            let requested = self.core.signal.requested.lock();
            self.core.signal.shutdown.store(true, Ordering::Relaxed);
            drop(requested);
            self.core.signal.changed.notify_all();
            // Waiting guarantees that the directory is unlocked afterwards.
            let _ = compactor.join();
        }
    }
}

impl Core {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let (segment, location) = {
            let state = self.read_state();
            let Some(&location) = state.index.get(key) else {
                return Ok(None);
            };
            (Arc::clone(&state.segments[&location.segment]), location)
        };
        // The lock is released before touching the disk. If compaction deletes
        // the file now, our handle still keeps its contents readable.
        segment.read_value(location.offset, location.len).map(Some)
    }

    fn append(&self, writer: &mut Writer, key: &[u8], value: Option<&[u8]>) -> Result<()> {
        let len = record::encoded_len(key, value) as u64;
        let has_records = writer.offset > segment::HEADER_LEN;
        if has_records && writer.offset + len > self.options.max_segment_bytes {
            self.rotate(writer)?;
            self.request_compaction_if_worthwhile();
        }

        let offset = writer.offset;
        writer.buf.clear();
        let at = writer.active.position(offset);
        record::encode(&mut writer.buf, at, key, value);
        if let Err(error) = writer.active.write_at(&writer.buf, offset) {
            // Don't leave half a record behind, for example on a full disk.
            writer.poisoned = writer.active.truncate(offset).is_err();
            return Err(error.into());
        }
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

    /// Merges all segments but the active one into a single new segment.
    ///
    /// The new segment takes the id of the newest one it replaces and is marked
    /// as compacted: "ignore every segment with a lower id". Renaming it into
    /// place is therefore the one atomic step that switches from the old data to
    /// the new, and deletion markers can be dropped, because no older segment
    /// that they still guard against will ever be read again.
    fn merge_sealed_segments(&self, _running: &MutexGuard<'_, ()>) -> Result<()> {
        let (sealed, mut live) = {
            let state = self.read_state();
            let mut sealed: Vec<_> = state.segments.values().cloned().collect();
            let active = sealed.pop().expect("there is always a segment");
            let live: Vec<_> = state
                .index
                .iter()
                .filter(|(_, location)| location.segment < active.id)
                .map(|(key, location)| (key.clone(), *location))
                .collect();
            (sealed, live)
        };
        let Some(target) = sealed.last().map(|segment| segment.id) else {
            return Ok(());
        };

        // A sealed record may be garbage only because of a newer one that has
        // not reached the disk yet. If we deleted it now and the power failed,
        // both versions would be gone. So the newer ones have to be synced first.
        sync(&mut *self.lock_writer()?)?;

        // Reading in log order is sequential, and thus much faster.
        live.sort_unstable_by_key(|(_, location)| (location.segment, location.offset));
        let segments: HashMap<u64, &Arc<Segment>> =
            sealed.iter().map(|segment| (segment.id, segment)).collect();
        let mut merged = Builder::new(&self.dir, target, true)?;
        for (key, location) in &mut live {
            if self.signal.shutdown.load(Ordering::Relaxed) {
                return Ok(()); // the unfinished file is removed on the next start
            }
            let value = segments[&location.segment].read_value(location.offset, location.len)?;
            location.offset = merged.append(key, Some(&value))?;
            location.segment = target;
        }
        let merged_len = merged.len();
        let merged = Arc::new(merged.publish()?);
        let mut sealed_len = 0;
        for segment in &sealed {
            sealed_len += segment.len()?;
        }

        let mut state = self.write_state();
        for (key, new) in live {
            // Keys written or deleted since we started are newer than our copy.
            if let Some(current) = state.index.get_mut(&key)
                && current.segment <= target
            {
                *current = new;
            }
        }
        for segment in &sealed {
            state.segments.remove(&segment.id);
        }
        state.segments.insert(target, merged);
        state.total_bytes = state.total_bytes + merged_len - sealed_len;
        drop(state);

        // `target` itself has already been replaced by the rename.
        for segment in &sealed[..sealed.len() - 1] {
            segment.delete()?;
        }
        Ok(())
    }

    fn request_compaction_if_worthwhile(&self) {
        let state = self.read_state();
        let garbage = state.total_bytes - state.live_bytes;
        if self.options.auto_compact && garbage > state.total_bytes / 2 {
            *self.signal.requested.lock().expect("signal lock") = true;
            self.signal.changed.notify_one();
        }
    }

    /// Body of the background thread.
    fn compact_when_requested(&self) {
        let shutdown = || self.signal.shutdown.load(Ordering::Relaxed);
        loop {
            let requested = self.signal.requested.lock().expect("signal lock");
            let mut requested = self
                .signal
                .changed
                .wait_while(requested, |requested| !*requested && !shutdown())
                .expect("signal lock");
            if shutdown() {
                return;
            }
            *requested = false;
            drop(requested);

            let result = self.merge_sealed_segments(&self.lock_compaction());
            *self.signal.last_error.lock().expect("signal lock") =
                result.err().map(|error| error.to_string());
        }
    }

    // Our own code doesn't panic while holding a lock, and every update to the
    // shared state is complete before its lock is released.

    fn lock_compaction(&self) -> MutexGuard<'_, ()> {
        self.compaction.lock().expect("compaction lock")
    }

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
            .field("dir", &self.core.dir)
            .field("options", &self.core.options)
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
    // A crash during compaction can leave segments that are already merged.
    let first = segments.iter().rposition(|segment| segment.compacted);
    let obsolete: Vec<_> = segments.drain(..first.unwrap_or(0)).collect();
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
    // Only now do we know that the merged data is intact.
    for segment in obsolete {
        segment.delete()?;
    }
    let active = segments.pop().expect("there is always a segment");
    Ok((state, active, end))
}

fn check_none_missing(segments: &[Arc<Segment>]) -> Result<()> {
    let first = &segments[0];
    let start = if first.compacted { first.id } else { 1 };
    for (expected, segment) in (start..).zip(segments) {
        if segment.id != expected {
            return Err(segment.corrupt(0, format!("segment {expected} is missing")));
        }
    }
    Ok(())
}
