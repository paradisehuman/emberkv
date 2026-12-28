//! What happens when the files are not the way we left them.

mod common;

use std::fs;
use std::path::Path;

use common::{fast, get, open, segments};
use emberkv::{Error, Options, Store};
use tempfile::tempdir;

/// Writes `a`, `b` and `c`, and returns the log size after each of them.
fn three_records(dir: &Path) -> Vec<usize> {
    let store = open(dir);
    ["a", "b", "c"]
        .iter()
        .map(|key| {
            store
                .set(key.as_bytes(), key.repeat(10).as_bytes())
                .unwrap();
            store.stats().total_bytes as usize
        })
        .collect()
}

#[test]
fn a_log_cut_at_any_byte_recovers_every_complete_record() {
    let original = tempdir().unwrap();
    let ends = three_records(original.path());
    let log = segments(original.path()).remove(0);
    let bytes = fs::read(&log).unwrap();

    for cut in ends[0]..=ends[2] {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join(log.file_name().unwrap()), &bytes[..cut]).unwrap();
        let store = open(dir.path());
        assert_eq!(get(&store, "a").as_deref(), Some("aaaaaaaaaa"), "cut {cut}");
        assert_eq!(get(&store, "b").is_some(), cut >= ends[1], "cut {cut}");
        assert_eq!(get(&store, "c").is_some(), cut >= ends[2], "cut {cut}");
    }
}

#[test]
fn writing_resumes_cleanly_after_a_torn_tail() {
    let dir = tempdir().unwrap();
    let ends = three_records(dir.path());
    let log = segments(dir.path()).remove(0);
    let bytes = fs::read(&log).unwrap();
    fs::write(&log, &bytes[..ends[2] - 1]).unwrap();

    open(dir.path()).set(b"d", b"after").unwrap();
    let store = open(dir.path());
    assert_eq!(get(&store, "b").as_deref(), Some("bbbbbbbbbb"));
    assert_eq!(get(&store, "c"), None);
    assert_eq!(get(&store, "d").as_deref(), Some("after"));
}

/// Some filesystems extend a file before its data arrives, leaving zeros.
#[test]
fn a_zero_filled_tail_is_treated_as_torn() {
    let dir = tempdir().unwrap();
    let ends = three_records(dir.path());
    let log = segments(dir.path()).remove(0);
    let mut bytes = fs::read(&log).unwrap();
    bytes.resize(ends[2] + 4096, 0);
    fs::write(&log, &bytes).unwrap();

    let store = open(dir.path());
    assert_eq!(store.len(), 3);
    assert_eq!(store.stats().total_bytes as usize, ends[2]);
}

/// A crash can only damage the end of the log. If good records follow the bad
/// one, something else happened, and dropping them silently would be data loss.
#[test]
fn damage_before_good_records_is_reported_not_truncated() {
    let dir = tempdir().unwrap();
    let ends = three_records(dir.path());
    let log = segments(dir.path()).remove(0);
    let mut bytes = fs::read(&log).unwrap();
    bytes[ends[0] + 15] ^= 1; // inside `b`
    fs::write(&log, &bytes).unwrap();

    match Store::open(dir.path()) {
        Err(Error::Corrupt { offset, .. }) => assert_eq!(offset as usize, ends[0]),
        other => panic!("expected corruption, got {other:?}"),
    }
    assert_eq!(fs::read(&log).unwrap(), bytes, "the evidence must be kept");
}

#[test]
fn a_damaged_length_field_does_not_hide_the_records_after_it() {
    let dir = tempdir().unwrap();
    let ends = three_records(dir.path());
    let log = segments(dir.path()).remove(0);
    let mut bytes = fs::read(&log).unwrap();
    bytes[ends[0] + 11] = 0x40; // `b` now claims to run past the end of the file
    fs::write(&log, &bytes).unwrap();
    assert!(matches!(
        Store::open(dir.path()),
        Err(Error::Corrupt { .. })
    ));
}

fn many_segments(dir: &Path) {
    let options = Options {
        max_segment_bytes: 256,
        ..fast()
    };
    let store = Store::open_with(dir, options).unwrap();
    for i in 0..20 {
        store
            .set(format!("key{i}").as_bytes(), &[b'x'; 40])
            .unwrap();
    }
}

#[test]
fn only_the_newest_segment_may_have_a_torn_tail() {
    let dir = tempdir().unwrap();
    many_segments(dir.path());
    let first = segments(dir.path()).remove(0);
    let bytes = fs::read(&first).unwrap();
    fs::write(&first, &bytes[..bytes.len() - 1]).unwrap();
    assert!(matches!(
        Store::open(dir.path()),
        Err(Error::Corrupt { .. })
    ));
}

#[test]
fn a_missing_segment_is_reported() {
    for missing in [0, 1] {
        let dir = tempdir().unwrap();
        many_segments(dir.path());
        fs::remove_file(&segments(dir.path())[missing]).unwrap();
        assert!(matches!(
            Store::open(dir.path()),
            Err(Error::Corrupt { .. })
        ));
    }
}

#[test]
fn a_file_that_is_not_a_segment_is_reported() {
    let dir = tempdir().unwrap();
    fs::write(
        dir.path().join("0000000001.log"),
        b"this is not a segment file",
    )
    .unwrap();
    assert!(matches!(
        Store::open(dir.path()),
        Err(Error::Corrupt { .. })
    ));
}

#[test]
fn bit_rot_after_opening_is_caught_on_read() {
    let dir = tempdir().unwrap();
    let store = open(dir.path());
    store.set(b"k", b"value").unwrap();
    let log = segments(dir.path()).remove(0);
    let mut bytes = fs::read(&log).unwrap();
    *bytes.last_mut().unwrap() ^= 1;
    fs::write(&log, &bytes).unwrap();
    assert!(matches!(store.get(b"k"), Err(Error::Corrupt { .. })));
}

#[test]
fn repair_saves_everything_but_the_damaged_record() {
    let dir = tempdir().unwrap();
    let ends = three_records(dir.path());
    let log = segments(dir.path()).remove(0);
    let mut bytes = fs::read(&log).unwrap();
    bytes[ends[0] + 15] ^= 1; // inside `b`
    fs::write(&log, &bytes).unwrap();

    let repairs = emberkv::repair(dir.path()).unwrap();
    assert_eq!(repairs.len(), 1);
    assert_eq!(repairs[0].lost_bytes as usize, ends[1] - ends[0]);
    assert_eq!(fs::read(&repairs[0].backup).unwrap(), bytes);

    let store = open(dir.path());
    assert_eq!(get(&store, "a").as_deref(), Some("aaaaaaaaaa"));
    assert_eq!(get(&store, "b"), None);
    assert_eq!(get(&store, "c").as_deref(), Some("cccccccccc"));
}

#[test]
fn repair_leaves_a_healthy_store_alone() {
    let dir = tempdir().unwrap();
    many_segments(dir.path());
    let before: Vec<_> = segments(dir.path())
        .iter()
        .map(|p| fs::read(p).unwrap())
        .collect();
    assert!(emberkv::repair(dir.path()).unwrap().is_empty());
    let after: Vec<_> = segments(dir.path())
        .iter()
        .map(|p| fs::read(p).unwrap())
        .collect();
    assert_eq!(before, after);
}

#[test]
fn a_second_repair_keeps_the_first_backup() {
    let dir = tempdir().unwrap();
    let ends = three_records(dir.path());
    let log = segments(dir.path()).remove(0);
    let mut backups = Vec::new();
    for _ in 0..2 {
        let mut bytes = fs::read(&log).unwrap();
        bytes[ends[0] + 15] ^= 1;
        fs::write(&log, &bytes).unwrap();
        backups.push(emberkv::repair(dir.path()).unwrap().remove(0).backup);
    }
    assert_ne!(backups[0], backups[1]);
    assert!(backups.iter().all(|path| path.exists()));
}
