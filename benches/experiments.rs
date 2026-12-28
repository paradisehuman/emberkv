//! Alternatives that were considered for the engine, reduced to their core.
//!
//! These don't use the store. They exist so that the claims in the README's
//! "What didn't work" section can be checked: `cargo bench --bench experiments`.

mod common;

use std::collections::HashMap;
use std::fs::File;
use std::hash::{BuildHasher, RandomState};
use std::io::{BufWriter, Read, Seek, SeekFrom, Write};
use std::os::unix::fs::FileExt;
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::thread::sleep;
use std::time::{Duration, Instant};

use common::{Rng, VALUE, heading, key, measure};

const RUN: Duration = Duration::from_secs(1);
const KEYS: u64 = 1_000_000;
const RECORD: usize = 129;

type Index = HashMap<Box<[u8]>, u64>;

fn main() {
    reads();
    buffering();
    commit_delay();
}

/// How should threads share the index and the file?
fn reads() {
    let new_file = || {
        let mut file = tempfile::tempfile().unwrap();
        file.write_all(&vec![1; KEYS as usize * RECORD]).unwrap();
        file
    };
    let read = |file: &File, offset| {
        let mut buf = vec![0; RECORD];
        file.read_exact_at(&mut buf, offset).unwrap();
        assert_eq!(buf[0], 1);
    };
    let pick = |t: u64, i: u64| Rng::new(t << 32 | (i + 1)).below(KEYS);

    let file = Arc::new(new_file());
    let copies: Vec<File> = (0..8).map(|_| new_file()).collect();
    let seeking = Mutex::new(file.try_clone().unwrap());
    let hasher = RandomState::new();
    let mut shards = vec![Index::new(); 64];
    let mut index = Index::new();
    for i in 0..KEYS {
        let (key, offset) = (key(i), i * RECORD as u64);
        shards[hasher.hash_one(key) as usize % 64].insert(key.into(), offset);
        index.insert(key.into(), offset);
    }
    let index = RwLock::new(index);
    let shards: Vec<_> = shards.into_iter().map(RwLock::new).collect();

    heading("Reads: sharing the index and the file");
    for threads in [1, 4, 8] {
        let run = |label: &str, op: &(dyn Fn(u64, u64) + Sync)| {
            measure(&format!("{label}, {threads} threads"), threads, RUN, op);
        };
        run("one lock, seek + read", &|t, i| {
            let offset = index.read().unwrap()[&key(pick(t, i))[..]];
            let mut buf = [0; RECORD];
            let mut file = seeking.lock().unwrap();
            file.seek(SeekFrom::Start(offset)).unwrap();
            file.read_exact(&mut buf).unwrap();
        });
        run("one lock, pread", &|t, i| {
            let (offset, file) = {
                let index = index.read().unwrap();
                (index[&key(pick(t, i))[..]], Arc::clone(&file))
            };
            read(&file, offset);
        });
        run("64 locks, pread", &|t, i| {
            let key = key(pick(t, i));
            let shard = &shards[hasher.hash_one(key) as usize % 64];
            let offset = shard.read().unwrap()[&key[..]];
            read(&file, offset);
        });
        run("no index, pread", &|t, i| {
            read(&file, pick(t, i) * RECORD as u64);
        });
        run("no index, a file each", &|t, i| {
            read(&copies[t as usize], pick(t, i) * RECORD as u64);
        });
    }
}

/// Is it worth collecting records in memory before handing them to the OS?
fn buffering() {
    heading("Buffered writes: one system call per record or per 64 KiB");
    let record = [VALUE.as_slice(), &[0; RECORD - 100]].concat();
    let file = Mutex::new(tempfile::tempfile().unwrap());
    measure("write per record", 1, RUN, |_, _| {
        file.lock().unwrap().write_all(&record).unwrap();
    });
    let file = Mutex::new(BufWriter::with_capacity(
        64 * 1024,
        tempfile::tempfile().unwrap(),
    ));
    measure("BufWriter", 1, RUN, |_, _| {
        file.lock().unwrap().write_all(&record).unwrap();
    });
}

/// Should the leader of a group commit wait for more writes to join?
fn commit_delay() {
    heading("Group commit: delay before the fsync");
    let ms = Duration::from_millis;
    for threads in [1, 16, 64] {
        for (name, delay) in [
            ("no delay", Delay::Fixed(ms(0))),
            ("1 ms", Delay::Fixed(ms(1))),
            ("5 ms", Delay::Fixed(ms(5))),
            ("adaptive", Delay::Adaptive(ms(1))),
        ] {
            let group = GroupCommit::new(delay);
            let label = format!("{name}, {threads} threads");
            measure(&label, threads, 2 * RUN, |_, _| group.write(&VALUE));
        }
    }
}

enum Delay {
    Fixed(Duration),
    /// Wait until this group is as large as the previous one, but no longer
    /// than this.
    Adaptive(Duration),
}

struct GroupCommit {
    file: File,
    delay: Delay,
    written: Mutex<u64>,
    state: Mutex<State>,
    synced: Condvar,
}

#[derive(Default)]
struct State {
    durable: u64,
    last_group: u64,
    syncing: bool,
}

impl GroupCommit {
    fn new(delay: Delay) -> GroupCommit {
        GroupCommit {
            file: tempfile::tempfile().unwrap(),
            delay,
            written: Mutex::new(0),
            state: Mutex::default(),
            synced: Condvar::new(),
        }
    }

    fn write(&self, bytes: &[u8]) {
        let ticket = {
            let mut written = self.written.lock().unwrap();
            let offset = *written * bytes.len() as u64;
            self.file.write_all_at(bytes, offset).unwrap();
            *written += 1;
            *written
        };
        let mut state = self.state.lock().unwrap();
        while state.durable < ticket {
            if state.syncing {
                state = self.synced.wait(state).unwrap();
                continue;
            }
            state.syncing = true;
            let expected = state.durable + state.last_group;
            drop(state);
            match self.delay {
                Delay::Fixed(Duration::ZERO) => {}
                Delay::Fixed(delay) => sleep(delay),
                Delay::Adaptive(limit) => {
                    let start = Instant::now();
                    while *self.written.lock().unwrap() < expected && start.elapsed() < limit {
                        sleep(Duration::from_micros(50));
                    }
                }
            }
            let written = *self.written.lock().unwrap();
            self.file.sync_data().unwrap();
            state = self.state.lock().unwrap();
            state.last_group = written - state.durable;
            state.durable = written;
            state.syncing = false;
            self.synced.notify_all();
        }
    }
}
