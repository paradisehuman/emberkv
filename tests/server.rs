//! Talks to a real server over TCP.

mod common;

use std::io::{ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::Path;
use std::thread::{self, JoinHandle};
use std::time::Duration;

use emberkv::client::{Client, ClientError};
use emberkv::{Options, Store, server};
use tempfile::tempdir;
use tokio::sync::oneshot;

/// A server in a background thread. It is shut down when dropped.
struct Server {
    addr: SocketAddr,
    stop: Option<oneshot::Sender<()>>,
    thread: Option<JoinHandle<()>>,
}

impl Server {
    fn start(dir: &Path) -> Server {
        Server::start_with(dir, common::fast(), server::DEFAULT_MAX_CONNECTIONS)
    }

    fn start_with(dir: &Path, options: Options, max_connections: usize) -> Server {
        let store = Store::open_with(dir, options).unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, stopped) = oneshot::channel::<()>();
        let thread = thread::spawn(move || {
            let runtime = tokio::runtime::Runtime::new().unwrap();
            runtime.block_on(async {
                let listener = tokio::net::TcpListener::from_std(listener).unwrap();
                let shutdown = async {
                    let _ = stopped.await;
                };
                server::serve(listener, store, max_connections, shutdown)
                    .await
                    .unwrap();
            });
        });
        Server {
            addr,
            stop: Some(stop),
            thread: Some(thread),
        }
    }

    fn client(&self) -> Client {
        Client::connect(self.addr).unwrap()
    }

    /// A plain connection that fails a test instead of hanging it.
    fn raw(&self) -> TcpStream {
        let stream = TcpStream::connect(self.addr).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        stream
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        drop(self.stop.take());
        let result = self.thread.take().unwrap().join();
        if !thread::panicking() {
            result.unwrap();
        }
    }
}

/// Sends `request` and checks that exactly `expected` comes back.
fn exchange(stream: &mut TcpStream, request: &str, expected: &str) {
    stream.write_all(request.as_bytes()).unwrap();
    expect(stream, expected);
}

fn expect(stream: &mut TcpStream, expected: &str) {
    let mut reply = vec![0; expected.len()];
    stream.read_exact(&mut reply).unwrap();
    assert_eq!(String::from_utf8_lossy(&reply), expected);
}

#[test]
fn client_and_server_understand_each_other() {
    let dir = tempdir().unwrap();
    let server = Server::start(dir.path());
    let mut client = server.client();
    assert_eq!(client.get(b"k").unwrap(), None);
    client.set(b"k", b"\0binary\r\n\xff").unwrap();
    assert_eq!(client.get(b"k").unwrap().unwrap(), b"\0binary\r\n\xff");
    assert!(client.delete(b"k").unwrap());
    assert!(!client.delete(b"k").unwrap());
    client.compact().unwrap();
    assert!(client.info().unwrap().contains("keys:0\r\n"));
}

#[test]
fn data_outlives_the_server() {
    let dir = tempdir().unwrap();
    let value = vec![b'x'; 1_000_000];
    Server::start(dir.path())
        .client()
        .set(b"k", &value)
        .unwrap();
    assert_eq!(
        Server::start(dir.path()).client().get(b"k").unwrap(),
        Some(value)
    );
}

#[test]
fn pipelined_commands_are_answered_in_order() {
    let dir = tempdir().unwrap();
    let server = Server::start_with(
        dir.path(),
        Options::default(), // with fsync, which must not reorder anything
        16,
    );
    exchange(
        &mut server.raw(),
        "*1\r\n$4\r\nPING\r\n\
         *3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\n1\r\n\
         *2\r\n$3\r\nget\r\n$1\r\na\r\n\
         *4\r\n$3\r\nDEL\r\n$1\r\na\r\n$1\r\na\r\n$1\r\nb\r\n\
         *2\r\n$6\r\nEXISTS\r\n$1\r\na\r\n\
         *1\r\n$6\r\nDBSIZE\r\n\
         *2\r\n$4\r\nECHO\r\n$2\r\nhi\r\n",
        "+PONG\r\n+OK\r\n$1\r\n1\r\n:1\r\n:0\r\n:0\r\n$2\r\nhi\r\n",
    );
}

#[test]
fn commands_may_arrive_in_pieces() {
    let dir = tempdir().unwrap();
    let server = Server::start(dir.path());
    let mut stream = server.raw();
    stream.set_nodelay(true).unwrap();
    for byte in b"*2\r\n$3\r\nGET\r\n$1\r\nk\r\n" {
        stream.write_all(&[*byte]).unwrap();
        thread::sleep(Duration::from_millis(1));
    }
    expect(&mut stream, "$-1\r\n");
}

#[test]
fn bad_commands_get_an_error_but_keep_the_connection() {
    let dir = tempdir().unwrap();
    let server = Server::start(dir.path());
    let mut stream = server.raw();
    exchange(
        &mut stream,
        "*1\r\n$4\r\nWHAT\r\n",
        "-ERR unknown command 'WHAT'\r\n",
    );
    exchange(
        &mut stream,
        "*1\r\n$3\r\nGET\r\n",
        "-ERR wrong number of arguments for 'get' command\r\n",
    );
    exchange(
        &mut stream,
        "*3\r\n$3\r\nSET\r\n$0\r\n\r\n$1\r\nv\r\n",
        "-ERR key must not be empty\r\n",
    );
    exchange(&mut stream, "*1\r\n$4\r\nPING\r\n", "+PONG\r\n");
}

#[test]
fn a_protocol_error_closes_only_that_connection() {
    let dir = tempdir().unwrap();
    let server = Server::start(dir.path());
    let mut good = server.raw();
    let mut bad = server.raw();
    bad.write_all(b"GET / HTTP/1.1\r\n\r\n").unwrap();
    let mut reply = String::new();
    bad.read_to_string(&mut reply).unwrap(); // returns once the server hangs up
    assert!(reply.starts_with("-ERR Protocol error"), "{reply}");
    exchange(&mut good, "*1\r\n$4\r\nPING\r\n", "+PONG\r\n");
}

#[test]
fn quit_is_acknowledged_and_closes_the_connection() {
    let dir = tempdir().unwrap();
    let server = Server::start(dir.path());
    let mut stream = server.raw();
    stream.write_all(b"*1\r\n$4\r\nQUIT\r\n").unwrap();
    let mut reply = String::new();
    stream.read_to_string(&mut reply).unwrap();
    assert_eq!(reply, "+OK\r\n");
}

#[test]
fn many_clients_can_write_durably_at_once() {
    const CLIENTS: usize = 32;
    const WRITES: usize = 10;
    let dir = tempdir().unwrap();
    let server = Server::start_with(dir.path(), Options::default(), CLIENTS);
    thread::scope(|scope| {
        for c in 0..CLIENTS {
            let mut client = server.client();
            scope.spawn(move || {
                for i in 0..WRITES {
                    let key = format!("{c}/{i}");
                    client.set(key.as_bytes(), key.as_bytes()).unwrap();
                    assert_eq!(client.get(key.as_bytes()).unwrap().unwrap(), key.as_bytes());
                }
            });
        }
    });
    drop(server);
    assert_eq!(common::open(dir.path()).len(), CLIENTS * WRITES);
}

/// `OK` is a promise that the write survives a power cut.
#[test]
fn a_write_is_synced_before_it_is_confirmed() {
    let dir = tempdir().unwrap();
    let server = Server::start_with(dir.path(), Options::default(), 1);
    let mut client = server.client();
    for n in 1..=3 {
        client.set(b"k", b"v").unwrap();
        let info = client.info().unwrap();
        assert!(info.contains(&format!("fsyncs:{n}\r\n")), "{info}");
    }
}

#[test]
fn an_idle_connection_does_not_delay_shutdown() {
    let dir = tempdir().unwrap();
    let server = Server::start(dir.path());
    let mut idle = server.client();
    idle.set(b"k", b"v").unwrap();
    drop(server);
    assert!(matches!(idle.get(b"k"), Err(ClientError::Io(_))));
    assert_eq!(common::open(dir.path()).len(), 1);
}

#[test]
fn connections_over_the_limit_wait_for_a_free_slot() {
    let dir = tempdir().unwrap();
    let server = Server::start_with(dir.path(), common::fast(), 1);
    let mut first = server.raw();
    exchange(&mut first, "*1\r\n$4\r\nPING\r\n", "+PONG\r\n");

    let mut second = server.raw();
    second
        .set_read_timeout(Some(Duration::from_millis(100)))
        .unwrap();
    second.write_all(b"*1\r\n$4\r\nPING\r\n").unwrap();
    let error = second.read(&mut [0; 8]).unwrap_err();
    assert!(matches!(
        error.kind(),
        ErrorKind::WouldBlock | ErrorKind::TimedOut
    ));

    drop(first);
    second
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    expect(&mut second, "+PONG\r\n");
}

/// Our own client could share a misunderstanding with our server. This one can't.
#[test]
fn an_independent_redis_client_works() {
    let dir = tempdir().unwrap();
    let server = Server::start(dir.path());
    let client = redis::Client::open(format!("redis://{}/", server.addr)).unwrap();
    let mut connection = client
        .get_connection_with_timeout(Duration::from_secs(5))
        .unwrap();
    let (set, got, deleted, missing): (String, String, i64, Option<String>) = redis::pipe()
        .cmd("SET")
        .arg("k")
        .arg("v")
        .cmd("GET")
        .arg("k")
        .cmd("DEL")
        .arg("k")
        .cmd("GET")
        .arg("k")
        .query(&mut connection)
        .unwrap();
    assert_eq!((&*set, &*got, deleted, missing), ("OK", "v", 1, None));
}
