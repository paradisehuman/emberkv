//! Benchmarks of the server, over real TCP connections on this machine.
//!
//! Clients and server compete for the same cores, so this measures the whole
//! round trip rather than the most the server could do.
//!
//! Run with `cargo bench --bench server`.

mod common;

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::Mutex;
use std::time::Duration;

use common::{Rng, VALUE, heading, key, measure, thousands};
use emberkv::{Options, Store, SyncPolicy, server};

const KEYS: u64 = 100_000;
const RUN: Duration = Duration::from_secs(2);

fn main() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let start = |sync| {
        let dir = tempfile::tempdir().unwrap();
        let options = Options {
            sync,
            ..Options::default()
        };
        let store = Store::open_with(dir.path(), options).unwrap();
        for i in 0..KEYS {
            store.set_nowait(&key(i), &VALUE).unwrap();
        }
        store.flush().unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let addr = listener.local_addr().unwrap();
        runtime.spawn(async move {
            let _dir = dir;
            let listener = tokio::net::TcpListener::from_std(listener).unwrap();
            let forever = std::future::pending();
            server::serve(listener, store, 1024, forever).await.unwrap();
        });
        addr
    };

    let relaxed = start(SyncPolicy::Interval(Duration::from_secs(1)));
    heading("One command per round trip");
    for clients in [1, 50] {
        run(relaxed, "GET", clients, 1);
        run(relaxed, "SET, fsync every second", clients, 1);
    }
    let durable = start(SyncPolicy::Always);
    for clients in [1, 50, 200] {
        run(durable, "SET, fsync always", clients, 1);
    }
    heading("16 commands per round trip (latency is per batch)");
    run(relaxed, "GET", 50, 16);
    run(relaxed, "SET, fsync every second", 50, 16);
    run(durable, "SET, fsync always", 50, 16);
}

fn run(addr: SocketAddr, label: &str, clients: u64, pipeline: u64) {
    let get = label.starts_with("GET");
    let reply_len = if get { "$100\r\n\r\n".len() + 100 } else { 5 } * pipeline as usize;
    let connections: Vec<_> = (0..clients)
        .map(|c| {
            let stream = TcpStream::connect(addr).unwrap();
            stream.set_nodelay(true).unwrap();
            Mutex::new((stream, Rng::new(c + 1), Vec::new(), vec![0; reply_len]))
        })
        .collect();
    let batches = measure(
        &format!("{label}, {clients} clients"),
        clients,
        RUN,
        |c, _| {
            let mut connection = connections[c as usize].lock().unwrap();
            let (stream, rng, request, reply) = &mut *connection;
            request.clear();
            for _ in 0..pipeline {
                let key = key(rng.below(KEYS));
                if get {
                    request.extend_from_slice(b"*2\r\n$3\r\nGET\r\n$16\r\n");
                    request.extend_from_slice(&key);
                } else {
                    request.extend_from_slice(b"*3\r\n$3\r\nSET\r\n$16\r\n");
                    request.extend_from_slice(&key);
                    request.extend_from_slice(b"\r\n$100\r\n");
                    request.extend_from_slice(&VALUE);
                }
                request.extend_from_slice(b"\r\n");
            }
            stream.write_all(request).unwrap();
            stream.read_exact(reply).unwrap();
            assert!(reply.starts_with(if get { b"$100" } else { b"+OK\r" }));
        },
    );
    if pipeline > 1 {
        let commands = thousands((batches * pipeline as f64) as u64);
        println!("  {:<34} {commands:>12} commands/s", "");
    }
}
