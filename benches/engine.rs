//! Benchmarks of the storage engine, without the network.
//!
//! Run with `cargo bench --bench engine`.

mod common;

use std::time::{Duration, Instant};

use common::{Rng, VALUE, heading, key, measure, thousands};
use emberkv::{Options, Store, SyncPolicy};

const KEYS: u64 = 1_000_000;
const RUN: Duration = Duration::from_secs(2);

fn main() {
    let options = |sync| Options {
        sync,
        ..Options::default()
    };

    heading("Durable writes (fsync before returning)");
    for threads in [1, 4, 16, 64] {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open_with(dir.path(), options(SyncPolicy::Always)).unwrap();
        measure(&format!("set, {threads} threads"), threads, RUN, |t, i| {
            store.set(&key(t * KEYS + i), &VALUE).unwrap();
        });
    }

    heading("Buffered writes (sync = never)");
    for threads in [1, 4] {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open_with(dir.path(), options(SyncPolicy::Never)).unwrap();
        measure(&format!("set, {threads} threads"), threads, RUN, |t, i| {
            store.set(&key(t * 100 * KEYS + i), &VALUE).unwrap();
        });
    }

    let dir = tempfile::tempdir().unwrap();
    let no_compaction = Options {
        auto_compact: false,
        ..options(SyncPolicy::Never)
    };
    let store = Store::open_with(dir.path(), no_compaction.clone()).unwrap();
    for i in 0..KEYS {
        store.set(&key(i), &VALUE).unwrap();
    }

    heading("Random reads, 1M keys, all cached by the OS");
    for threads in [1, 4, 8] {
        measure(&format!("get, {threads} threads"), threads, RUN, |t, i| {
            let mut rng = Rng::new(t << 32 | (i + 1));
            assert!(store.get(&key(rng.below(KEYS))).unwrap().is_some());
        });
    }

    println!("\nStartup and compaction, 1M keys");
    for i in 0..KEYS {
        store.set(&key(i), &VALUE).unwrap();
    }
    let before = store.stats().total_bytes;
    drop(store);
    let start = Instant::now();
    let store = Store::open_with(dir.path(), no_compaction).unwrap();
    timing("recover", before, start.elapsed());
    let start = Instant::now();
    store.compact().unwrap();
    timing("compact, half garbage", before, start.elapsed());
}

fn timing(label: &str, bytes: u64, took: Duration) {
    println!(
        "  {label:<34} {:>12} in {:.2} s, {:.0} MB/s",
        format!("{} MB", thousands(bytes / 1_000_000)),
        took.as_secs_f64(),
        bytes as f64 / 1e6 / took.as_secs_f64()
    );
}
