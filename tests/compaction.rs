//! Reclaiming space without ever losing data.

mod common;

use std::fs;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use common::{fast, get, open, segments};
use emberkv::{Error, Options, Store};
use tempfile::tempdir;

fn small_segments() -> Options {
    Options {
        max_segment_bytes: 1024,
        auto_compact: false,
        ..fast()
    }
}

/// 10 keys, overwritten 20 times each. `key0` is deleted at the end.
fn fill(store: &Store) {
    for round in 0..20 {
        for i in 0..10 {
            let value = format!("value {round}");
            store
                .set(format!("key{i}").as_bytes(), value.as_bytes())
                .unwrap();
        }
    }
    store.delete(b"key0").unwrap();
}

fn assert_filled(store: &Store) {
    assert_eq!(get(store, "key0"), None);
    for i in 1..10 {
        assert_eq!(get(store, &format!("key{i}")).as_deref(), Some("value 19"));
    }
    assert_eq!(store.len(), 9);
}

#[test]
fn compaction_reclaims_space_and_keeps_live_data() {
    let dir = tempdir().unwrap();
    let store = Store::open_with(dir.path(), small_segments()).unwrap();
    fill(&store);
    let before = store.stats();
    store.compact().unwrap();
    let after = store.stats();

    assert_filled(&store);
    assert!(after.total_bytes < before.total_bytes / 10, "{after:?}");
    assert_eq!(after.live_bytes, before.live_bytes);
    assert_eq!(after.segments, segments(dir.path()).len());
    let on_disk: u64 = segments(dir.path())
        .iter()
        .map(|path| fs::metadata(path).unwrap().len())
        .sum();
    assert_eq!(after.total_bytes, on_disk);

    drop(store);
    let store = open(dir.path());
    assert_filled(&store);
    assert_eq!(store.stats().total_bytes, on_disk);
}

#[test]
fn a_store_can_be_written_and_compacted_again_after_compaction() {
    let dir = tempdir().unwrap();
    let store = Store::open_with(dir.path(), small_segments()).unwrap();
    for _ in 0..3 {
        fill(&store);
        store.compact().unwrap();
        assert_filled(&store);
    }
    drop(store);
    assert_filled(&open(dir.path()));
}

#[test]
fn compacting_an_empty_store_is_harmless() {
    let dir = tempdir().unwrap();
    let store = open(dir.path());
    store.compact().unwrap();
    store.compact().unwrap();
    assert!(store.is_empty());
}

/// The new segment is published first and the old ones deleted afterwards. If we
/// crash in between, replaying the old ones must not bring `key0` back.
#[test]
fn a_crash_before_old_segments_are_deleted_does_not_resurrect_keys() {
    let dir = tempdir().unwrap();
    let store = Store::open_with(dir.path(), small_segments()).unwrap();
    fill(&store);
    let old: Vec<_> = segments(dir.path())
        .into_iter()
        .map(|path| (fs::read(&path).unwrap(), path))
        .collect();
    store.compact().unwrap();
    drop(store);
    let compacted = segments(dir.path());
    for (bytes, path) in &old {
        if !compacted.contains(path) {
            fs::write(path, bytes).unwrap();
        }
    }
    assert!(segments(dir.path()).len() > compacted.len());

    assert_filled(&open(dir.path()));
    assert_eq!(segments(dir.path()), compacted, "leftovers are cleaned up");
}

#[test]
fn a_crash_before_the_new_segment_is_published_changes_nothing() {
    let dir = tempdir().unwrap();
    fill(&Store::open_with(dir.path(), small_segments()).unwrap());
    let tmp = dir.path().join("0000000003.tmp");
    fs::write(&tmp, b"EMBR half-written").unwrap();
    assert_filled(&open(dir.path()));
    assert!(!tmp.exists());
}

#[test]
fn compaction_stops_at_damaged_data_instead_of_dropping_it() {
    let dir = tempdir().unwrap();
    let store = Store::open_with(dir.path(), small_segments()).unwrap();
    store.set(b"victim", &[b'x'; 100]).unwrap();
    fill(&store);
    let first = segments(dir.path()).remove(0);
    let mut bytes = fs::read(&first).unwrap();
    bytes[60] ^= 1;
    fs::write(&first, &bytes).unwrap();

    assert!(matches!(store.compact(), Err(Error::Corrupt { .. })));
    assert_eq!(fs::read(&first).unwrap(), bytes);
    assert_eq!(get(&store, "key5").as_deref(), Some("value 19"));
}

/// Sets a flag even when the test panics, so that its threads always stop.
struct SetOnDrop<'a>(&'a AtomicBool);

impl Drop for SetOnDrop<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

#[test]
fn reads_and_writes_continue_during_compaction() {
    let dir = tempdir().unwrap();
    let store = Store::open_with(dir.path(), small_segments()).unwrap();
    let keys: Vec<String> = (0..50).map(|i| format!("key{i}")).collect();
    let write_round = |round: u32| {
        for key in &keys {
            store
                .set(key.as_bytes(), round.to_string().as_bytes())
                .unwrap();
        }
    };
    write_round(0);

    let done = AtomicBool::new(false);
    let last_round = thread::scope(|scope| {
        let writer = scope.spawn(|| {
            let mut round = 0;
            while !done.load(Ordering::Relaxed) {
                round += 1;
                write_round(round);
            }
            round
        });
        scope.spawn(|| {
            let mut seen = vec![0; keys.len()];
            while !done.load(Ordering::Relaxed) {
                for (key, seen) in keys.iter().zip(&mut seen) {
                    let now: u32 = get(&store, key).expect("key vanished").parse().unwrap();
                    assert!(now >= *seen, "{key} went back in time");
                    *seen = now;
                }
            }
        });
        let stop = SetOnDrop(&done);
        for _ in 0..10 {
            store.compact().unwrap();
        }
        drop(stop);
        writer.join().unwrap()
    });

    drop(store);
    let store = open(dir.path());
    for key in &keys {
        assert_eq!(get(&store, key), Some(last_round.to_string()));
    }
}

#[test]
fn garbage_is_compacted_in_the_background() {
    let dir = tempdir().unwrap();
    let options = Options {
        auto_compact: true,
        ..small_segments()
    };
    let store = Store::open_with(dir.path(), options).unwrap();
    fill(&store);
    let deadline = Instant::now() + Duration::from_secs(10);
    while store.stats().total_bytes > 3 * 1024 {
        assert!(Instant::now() < deadline, "{:?}", store.stats());
        // Compaction is considered whenever a segment fills up.
        store.set(b"key1", b"value 19").unwrap();
    }
    assert_filled(&store);
}
