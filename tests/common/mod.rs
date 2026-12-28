#![allow(dead_code)] // each test binary uses a different subset

use std::path::{Path, PathBuf};

use emberkv::{Options, Store, SyncPolicy};

/// Skips fsync: these tests damage files by hand, they don't cut the power.
pub fn fast() -> Options {
    Options {
        sync: SyncPolicy::Never,
        ..Options::default()
    }
}

pub fn open(dir: &Path) -> Store {
    Store::open_with(dir, fast()).unwrap()
}

/// Segment files, oldest first.
pub fn segments(dir: &Path) -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "log"))
        .collect();
    files.sort();
    files
}

pub fn get(store: &Store, key: &str) -> Option<String> {
    store
        .get(key.as_bytes())
        .unwrap()
        .map(|value| String::from_utf8(value).unwrap())
}
