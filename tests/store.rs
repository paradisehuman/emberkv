//! Everyday behaviour of the store.

mod common;

use common::{fast, get, open, segments};
use emberkv::{Error, Options, Store};
use tempfile::tempdir;

#[test]
fn get_returns_what_was_set() {
    let dir = tempdir().unwrap();
    let store = open(dir.path());
    store.set(b"lang", b"rust").unwrap();
    assert_eq!(get(&store, "lang").as_deref(), Some("rust"));
}

#[test]
fn missing_key_is_none() {
    let dir = tempdir().unwrap();
    assert_eq!(get(&open(dir.path()), "nope"), None);
}

#[test]
fn last_write_wins() {
    let dir = tempdir().unwrap();
    let store = open(dir.path());
    store.set(b"k", b"old").unwrap();
    store.set(b"k", b"new").unwrap();
    assert_eq!(get(&store, "k").as_deref(), Some("new"));
    assert_eq!(store.len(), 1);
}

#[test]
fn delete_reports_whether_the_key_existed() {
    let dir = tempdir().unwrap();
    let store = open(dir.path());
    store.set(b"k", b"v").unwrap();
    assert!(store.delete(b"k").unwrap());
    assert!(!store.delete(b"k").unwrap());
    assert_eq!(get(&store, "k"), None);
}

#[test]
fn deleting_a_missing_key_writes_nothing() {
    let dir = tempdir().unwrap();
    let store = open(dir.path());
    let before = store.stats().total_bytes;
    store.delete(b"nope").unwrap();
    assert_eq!(store.stats().total_bytes, before);
}

#[test]
fn data_survives_reopening() {
    let dir = tempdir().unwrap();
    {
        let store = Store::open(dir.path()).unwrap();
        store.set(b"kept", b"1").unwrap();
        store.set(b"changed", b"old").unwrap();
        store.set(b"changed", b"new").unwrap();
        store.set(b"gone", b"x").unwrap();
        store.delete(b"gone").unwrap();
    }
    let store = open(dir.path());
    assert_eq!(get(&store, "kept").as_deref(), Some("1"));
    assert_eq!(get(&store, "changed").as_deref(), Some("new"));
    assert_eq!(get(&store, "gone"), None);
    assert_eq!(store.len(), 2);
}

#[test]
fn keys_and_values_may_be_any_bytes() {
    let dir = tempdir().unwrap();
    let key = [0, 255, b'\n', b'\r'];
    let value: Vec<u8> = (0..=255).cycle().take(100_000).collect();
    open(dir.path()).set(&key, &value).unwrap();
    let store = open(dir.path());
    assert_eq!(store.get(&key).unwrap(), Some(value));
}

#[test]
fn out_of_range_sizes_are_rejected_and_leave_the_store_usable() {
    let dir = tempdir().unwrap();
    let store = open(dir.path());
    let long_key = vec![b'k'; emberkv::MAX_KEY_LEN + 1];
    let long_value = vec![b'v'; emberkv::MAX_VALUE_LEN + 1];
    assert!(matches!(store.set(b"", b"v"), Err(Error::EmptyKey)));
    assert!(matches!(
        store.set(&long_key, b"v"),
        Err(Error::KeyTooLarge { .. })
    ));
    assert!(matches!(
        store.set(b"k", &long_value),
        Err(Error::ValueTooLarge { .. })
    ));
    store.set(b"k", b"v").unwrap();
    assert_eq!(get(&store, "k").as_deref(), Some("v"));
}

#[test]
fn a_directory_can_only_be_opened_once() {
    let dir = tempdir().unwrap();
    let store = open(dir.path());
    assert!(matches!(Store::open(dir.path()), Err(Error::Locked { .. })));
    drop(store);
    open(dir.path());
}

#[test]
fn the_log_is_split_into_segments_and_all_of_them_stay_readable() {
    let dir = tempdir().unwrap();
    let options = Options {
        max_segment_bytes: 1024,
        ..fast()
    };
    let store = Store::open_with(dir.path(), options).unwrap();
    for i in 0..100 {
        store
            .set(format!("key{i}").as_bytes(), &[b'x'; 50])
            .unwrap();
    }
    assert!(segments(dir.path()).len() > 3);
    assert_eq!(store.stats().segments, segments(dir.path()).len());
    drop(store);

    let store = open(dir.path());
    for i in 0..100 {
        assert_eq!(get(&store, &format!("key{i}")).unwrap().len(), 50);
    }
}

#[test]
fn stats_separate_live_data_from_garbage() {
    let dir = tempdir().unwrap();
    let store = open(dir.path());
    store.set(b"k", &[b'a'; 1000]).unwrap();
    let live = store.stats().live_bytes;
    store.set(b"k", &[b'b'; 1000]).unwrap();
    let stats = store.stats();
    assert_eq!(stats.live_bytes, live);
    assert!(stats.total_bytes >= 2 * live);
    store.delete(b"k").unwrap();
    assert_eq!(store.stats().live_bytes, 0);
}
