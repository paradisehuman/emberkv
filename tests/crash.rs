//! Kills a real server without warning, over and over, on the same data.
//!
//! This shows that a crash of the process loses nothing. It can't simulate a
//! power cut, because the operating system keeps its cache.

mod common;

use std::io::{BufRead, BufReader};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::Duration;

use emberkv::client::Client;
use tempfile::tempdir;

const WRITERS: usize = 8;

struct Server {
    process: Child,
    addr: String,
}

impl Server {
    fn start(dir: &Path) -> Server {
        let mut process = Command::new(env!("CARGO_BIN_EXE_ember"))
            .args(["serve", "--addr", "127.0.0.1:0", "--dir"])
            .arg(dir)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut line = String::new();
        let stdout = process.stdout.take().unwrap();
        BufReader::new(stdout).read_line(&mut line).unwrap();
        let addr = line.trim().rsplit(' ').next().unwrap().to_string();
        Server { process, addr }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.process.kill(); // SIGKILL: no chance to clean up
        let _ = self.process.wait();
    }
}

#[test]
fn acknowledged_writes_survive_kill_9() {
    let dir = tempdir().unwrap();
    // The highest number that each writer got an OK for. It counts up forever.
    let acknowledged: Vec<AtomicU64> = (0..WRITERS).map(|_| AtomicU64::new(0)).collect();

    for round in 0..8 {
        let server = Server::start(dir.path());
        let addr = server.addr.clone();
        thread::scope(|scope| {
            for (w, acknowledged) in acknowledged.iter().enumerate() {
                let mut client = Client::connect(&addr).unwrap();
                scope.spawn(move || {
                    // Overwrites one key, and leaves a trail of others.
                    for n in acknowledged.load(Ordering::Relaxed) + 1.. {
                        let value = n.to_string();
                        let ok = client.set(format!("last/{w}").as_bytes(), value.as_bytes());
                        let ok = ok.and_then(|()| {
                            client.set(format!("trail/{w}/{n}").as_bytes(), value.as_bytes())
                        });
                        if ok.is_err() {
                            return; // the server was killed
                        }
                        acknowledged.store(n, Ordering::Relaxed);
                    }
                });
            }
            let mut compactor = Client::connect(&addr).unwrap();
            scope.spawn(move || {
                while compactor.compact().is_ok() {
                    thread::sleep(Duration::from_millis(20));
                }
            });
            thread::sleep(Duration::from_millis(100 + round * 37));
            drop(server);
        });

        let store = common::open(dir.path());
        for (w, acknowledged) in acknowledged.iter().enumerate() {
            let acknowledged = acknowledged.load(Ordering::Relaxed);
            let last = common::get(&store, &format!("last/{w}"));
            let last: u64 = last.map_or(0, |value| value.parse().unwrap());
            // One more write may have arrived without us seeing the reply.
            assert!(
                (acknowledged..=acknowledged + 1).contains(&last),
                "round {round}"
            );
            for n in 1..=acknowledged {
                let trail = common::get(&store, &format!("trail/{w}/{n}"));
                assert_eq!(trail, Some(n.to_string()), "round {round}");
            }
        }
    }
    let total: u64 = acknowledged.iter().map(|n| n.load(Ordering::Relaxed)).sum();
    println!("{total} rounds of writes were acknowledged");
    assert!(total > 100, "only {total}, this didn't test much");
}
