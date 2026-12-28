//! When writes reach the disk, and how many fsyncs that takes.

mod common;

use std::sync::Barrier;
use std::thread;
use std::time::{Duration, Instant};

use common::{fast, get, open};
use emberkv::{Options, Store, SyncPolicy};
use tempfile::tempdir;

fn with_sync(sync: SyncPolicy) -> Options {
    Options { sync, ..fast() }
}

#[test]
fn every_durable_write_is_synced_before_it_returns() {
    let dir = tempdir().unwrap();
    let store = Store::open_with(dir.path(), with_sync(SyncPolicy::Always)).unwrap();
    store.set(b"a", b"1").unwrap();
    assert_eq!(store.stats().fsyncs, 1);
    store.delete(b"a").unwrap();
    assert_eq!(store.stats().fsyncs, 2);
}

#[test]
fn one_fsync_covers_all_writes_before_it() {
    let dir = tempdir().unwrap();
    let store = Store::open_with(dir.path(), with_sync(SyncPolicy::Always)).unwrap();
    let first = store.set_nowait(b"first", b"1").unwrap();
    for i in 0..100u8 {
        store.set_nowait(&[i], b"v").unwrap();
    }
    let last = store.delete_nowait(b"first").unwrap().unwrap();
    assert_eq!(store.stats().fsyncs, 0);
    store.commit(last).unwrap();
    store.commit(first).unwrap();
    assert_eq!(store.stats().fsyncs, 1);
}

#[test]
fn concurrent_writers_share_fsyncs_and_lose_nothing() {
    const THREADS: usize = 16;
    const WRITES: usize = 10;
    let dir = tempdir().unwrap();
    let store = Store::open_with(dir.path(), with_sync(SyncPolicy::Always)).unwrap();
    let start = Barrier::new(THREADS);
    thread::scope(|scope| {
        for t in 0..THREADS {
            let (store, start) = (&store, &start);
            scope.spawn(move || {
                start.wait();
                for i in 0..WRITES {
                    store.set(format!("{t}/{i}").as_bytes(), b"v").unwrap();
                }
            });
        }
    });
    let fsyncs = store.stats().fsyncs as usize;
    assert!(
        (1..=THREADS * WRITES / 2).contains(&fsyncs),
        "{fsyncs} fsyncs"
    );
    drop(store);
    assert_eq!(open(dir.path()).len(), THREADS * WRITES);
}

#[test]
fn sync_never_means_never() {
    let dir = tempdir().unwrap();
    let store = Store::open_with(dir.path(), with_sync(SyncPolicy::Never)).unwrap();
    let ticket = store.set_nowait(b"a", b"1").unwrap();
    store.commit(ticket).unwrap();
    assert_eq!(store.stats().fsyncs, 0);
    store.flush().unwrap();
    assert_eq!(store.stats().fsyncs, 1);
}

/// If the process crashed, what we recover may only exist in the OS cache.
#[test]
fn recovered_data_is_not_assumed_to_be_on_disk() {
    let dir = tempdir().unwrap();
    open(dir.path()).set(b"a", b"1").unwrap();
    let store = open(dir.path());
    store.flush().unwrap();
    assert_eq!(store.stats().fsyncs, 1);
    store.flush().unwrap();
    assert_eq!(store.stats().fsyncs, 1);
}

#[test]
fn interval_syncs_in_the_background_only_when_there_is_something_new() {
    let dir = tempdir().unwrap();
    let interval = SyncPolicy::Interval(Duration::from_millis(10));
    let store = Store::open_with(dir.path(), with_sync(interval)).unwrap();
    thread::sleep(Duration::from_millis(50));
    assert_eq!(store.stats().fsyncs, 0);

    store.set(b"a", b"1").unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while store.stats().fsyncs == 0 {
        assert!(Instant::now() < deadline, "never synced");
        thread::sleep(Duration::from_millis(1));
    }
    drop(store);
    assert_eq!(get(&open(dir.path()), "a").as_deref(), Some("1"));
}
