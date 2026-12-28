//! A TCP server that speaks the Redis protocol.

use std::future::Future;
use std::io;
use std::sync::Arc;
use std::time::Duration;

use bytes::{Buf, BytesMut};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, mpsc, oneshot, watch};
use tokio::task::{JoinSet, spawn_blocking};

use crate::resp::{self, Reply};
use crate::{Result, Store, SyncPolicy, Ticket};

pub const DEFAULT_MAX_CONNECTIONS: usize = 1024;

/// Send what we have once this many bytes of replies have piled up.
const MAX_BUFFERED_REPLIES: usize = 1024 * 1024;
/// How long clients get to receive their last replies on shutdown.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(5);

/// Serves `store` until `shutdown` completes, then finishes the commands that
/// have already arrived and flushes the store.
///
/// Connections over `max_connections` wait until another one is closed.
pub async fn serve(
    listener: TcpListener,
    store: Store,
    max_connections: usize,
    shutdown: impl Future<Output = ()>,
) -> Result<()> {
    let store = Arc::new(store);
    let committer = Committer::spawn(Arc::clone(&store));
    let slots = Arc::new(Semaphore::new(max_connections));
    let (stop, stopped) = watch::channel(());
    let mut connections = JoinSet::new();
    tokio::pin!(shutdown);

    loop {
        let accept = async {
            let slot = Arc::clone(&slots).acquire_owned().await;
            (slot, listener.accept().await)
        };
        let (slot, stream) = tokio::select! {
            () = &mut shutdown => break,
            Some(_) = connections.join_next() => continue, // forget finished ones
            (slot, accepted) = accept => match accepted {
                Ok((stream, _)) => (slot, stream),
                Err(_) => {
                    // Either that client is gone already, or we are out of file
                    // descriptors. Existing clients must not suffer from it.
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                }
            },
        };
        let connection = Connection {
            stream,
            store: Arc::clone(&store),
            committer: committer.clone(),
        };
        let stopped = stopped.clone();
        connections.spawn(async move {
            let _slot = slot;
            // An error means that the client is gone. Nobody is left to tell.
            let _ = connection.run(stopped).await;
        });
    }

    drop(listener);
    drop(stop);
    let all_done = async { while connections.join_next().await.is_some() {} };
    let _ = tokio::time::timeout(SHUTDOWN_GRACE, all_done).await;
    connections.shutdown().await;
    committer.finish().await;
    blocking(move || store.flush()).await
}

struct Connection {
    stream: TcpStream,
    store: Arc<Store>,
    committer: Committer,
}

/// What to do after a batch of commands.
enum Next {
    /// All complete commands were executed, wait for more.
    Read,
    /// There are more commands in the buffer.
    Continue,
    /// Run a compaction, which takes long, and then continue.
    Compact,
    Close,
}

impl Connection {
    async fn run(mut self, mut stopped: watch::Receiver<()>) -> io::Result<()> {
        self.stream.set_nodelay(true)?;
        let mut input = BytesMut::with_capacity(16 * 1024);
        let mut output = Vec::new();
        loop {
            let (last_write, next) = execute_all(&self.store, &mut input, &mut output);

            // No reply may leave before the writes it confirms are durable. One
            // commit covers the whole batch, which makes pipelining fast.
            if let Some(ticket) = last_write
                && let Err(message) = self.committer.commit(&self.store, ticket).await
            {
                output.clear();
                write_error(&mut output, message);
                self.stream.write_all(&output).await?;
                return self.stream.shutdown().await;
            }
            self.stream.write_all(&output).await?;
            output.clear();

            match next {
                Next::Read => {}
                Next::Continue => continue,
                Next::Compact => {
                    let store = Arc::clone(&self.store);
                    match blocking(move || store.compact()).await {
                        Ok(()) => resp::write_reply(&mut output, &Reply::Simple(b"OK")),
                        Err(error) => write_error(&mut output, error),
                    }
                    continue;
                }
                Next::Close => return self.stream.shutdown().await,
            }
            tokio::select! {
                read = self.stream.read_buf(&mut input) => if read? == 0 {
                    return Ok(());
                },
                _ = stopped.changed() => return Ok(()),
            }
        }
    }
}

/// Executes the complete commands in `input` and appends their replies to
/// `output`. Returns the last write, which the replies must wait for.
fn execute_all(
    store: &Store,
    input: &mut BytesMut,
    output: &mut Vec<u8>,
) -> (Option<Ticket>, Next) {
    let mut last_write = None;
    while output.len() < MAX_BUFFERED_REPLIES {
        let (args, len) = match resp::parse_command(input) {
            Ok(Some(command)) => command,
            Ok(None) => return (last_write, Next::Read),
            Err(error) => {
                write_error(output, error);
                return (last_write, Next::Close);
            }
        };
        let next = execute(store, &args, output, &mut last_write);
        input.advance(len);
        if let Some(next) = next {
            return (last_write, next);
        }
    }
    (last_write, Next::Continue)
}

/// Executes one command. Returns `Some` if it can't be followed by the next one
/// right away.
fn execute(
    store: &Store,
    args: &[&[u8]],
    output: &mut Vec<u8>,
    last_write: &mut Option<Ticket>,
) -> Option<Next> {
    let (name, args) = args
        .split_first()
        .expect("the parser rejects empty commands");
    let info;
    let value;
    let result = match (name.to_ascii_uppercase().as_slice(), args) {
        (b"GET", [key]) => match store.get(key) {
            Ok(found) => {
                value = found;
                Ok(value.as_deref().map_or(Reply::Null, Reply::Bulk))
            }
            Err(error) => Err(error),
        },
        (b"SET", [key, value]) => store.set_nowait(key, value).map(|ticket| {
            *last_write = Some(ticket);
            Reply::Simple(b"OK")
        }),
        (b"DEL", [_, ..]) => delete_all(store, args, last_write).map(Reply::Integer),
        (b"EXISTS", [_, ..]) => {
            let found = args.iter().filter(|key| store.contains_key(key)).count();
            Ok(Reply::Integer(found as i64))
        }
        (b"DBSIZE", []) => Ok(Reply::Integer(store.len() as i64)),
        (b"PING", []) => Ok(Reply::Simple(b"PONG")),
        (b"PING" | b"ECHO", [message]) => Ok(Reply::Bulk(message)),
        (b"INFO", _) => {
            info = info_text(store);
            Ok(Reply::Bulk(info.as_bytes()))
        }
        (b"COMPACT", []) => return Some(Next::Compact),
        (b"QUIT", _) => {
            resp::write_reply(output, &Reply::Simple(b"OK"));
            return Some(Next::Close);
        }
        // redis-cli asks for this on startup, to offer completions.
        (b"COMMAND", _) => {
            output.extend_from_slice(b"*0\r\n");
            return None;
        }
        (b"GET" | b"SET" | b"DEL" | b"EXISTS" | b"DBSIZE" | b"PING" | b"ECHO" | b"COMPACT", _) => {
            let name = String::from_utf8_lossy(name).to_lowercase();
            write_error(
                output,
                format!("wrong number of arguments for '{name}' command"),
            );
            return None;
        }
        _ => {
            let name = String::from_utf8_lossy(&name[..name.len().min(64)]);
            write_error(output, format!("unknown command '{name}'"));
            return None;
        }
    };
    match result {
        Ok(reply) => resp::write_reply(output, &reply),
        Err(error) => write_error(output, error),
    }
    None
}

fn delete_all(store: &Store, keys: &[&[u8]], last_write: &mut Option<Ticket>) -> Result<i64> {
    let mut deleted = 0;
    for key in keys {
        if let Some(ticket) = store.delete_nowait(key)? {
            *last_write = Some(ticket);
            deleted += 1;
        }
    }
    Ok(deleted)
}

fn info_text(store: &Store) -> String {
    let stats = store.stats();
    format!(
        "keys:{}\r\nsegments:{}\r\nlive_bytes:{}\r\ntotal_bytes:{}\r\nfsyncs:{}\r\n\
         compaction_error:{}\r\n",
        stats.keys,
        stats.segments,
        stats.live_bytes,
        stats.total_bytes,
        stats.fsyncs,
        store.compaction_error().unwrap_or_default()
    )
}

fn write_error(output: &mut Vec<u8>, message: impl ToString) {
    let message = format!("ERR {}", message.to_string());
    resp::write_reply(output, &Reply::Error(message.as_bytes()));
}

type CommitRequest = (Ticket, oneshot::Sender<std::result::Result<(), String>>);

/// Waits for fsyncs on behalf of all connections.
///
/// [`Store::commit`] blocks its thread. Calling it from every connection would
/// need a thread for each of them, so a single task collects the requests that
/// are waiting and makes one call for the newest write among them.
#[derive(Clone)]
struct Committer {
    requests: mpsc::Sender<CommitRequest>,
    stopped: watch::Receiver<()>,
}

impl Committer {
    fn spawn(store: Arc<Store>) -> Committer {
        let (requests, mut queue) = mpsc::channel::<CommitRequest>(1024);
        let (running, stopped) = watch::channel(());
        tokio::spawn(async move {
            let _running = running;
            let mut waiting = Vec::new();
            while queue.recv_many(&mut waiting, 1024).await > 0 {
                let newest = waiting.iter().map(|(ticket, _)| *ticket).max();
                let newest = newest.expect("at least one request was received");
                let store = Arc::clone(&store);
                let result = blocking(move || store.commit(newest)).await;
                let result = result.map_err(|error| error.to_string());
                for (_, reply) in waiting.drain(..) {
                    let _ = reply.send(result.clone());
                }
            }
        });
        Committer { requests, stopped }
    }

    async fn commit(&self, store: &Store, ticket: Ticket) -> std::result::Result<(), String> {
        if store.options().sync != SyncPolicy::Always {
            return Ok(());
        }
        let (reply, result) = oneshot::channel();
        let gone = |_| "the server is shutting down".to_string();
        self.requests
            .send((ticket, reply))
            .await
            .map_err(|_| gone(()))?;
        result.await.map_err(|_| gone(()))?
    }

    /// Stops the task and waits until it has released the store.
    async fn finish(self) {
        let Committer {
            requests,
            mut stopped,
        } = self;
        drop(requests);
        let _ = stopped.changed().await;
    }
}

/// Runs disk operations on a thread where they can't hold up other connections.
async fn blocking<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> T {
    spawn_blocking(work)
        .await
        .expect("storage code doesn't panic")
}
