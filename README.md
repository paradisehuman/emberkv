# emberkv

[![CI](https://github.com/paradisehuman/emberkv/actions/workflows/ci.yml/badge.svg)](https://github.com/paradisehuman/emberkv/actions/workflows/ci.yml)

A small persistent key-value store in Rust. Think of a mini Redis that keeps its
data on disk and gets it back after a crash.

![Demo: storing values, killing the server, and finding the data intact](docs/demo.gif)

- **Crash-safe.** Every record is checksummed. Once a write is confirmed, it is on disk.
- **Compacts itself** in the background, while reads and writes continue.
- **Speaks the Redis protocol**, so existing clients work.
- **Usable as a library**, a command-line tool, or a server.

## Usage

```sh
cargo install --git https://github.com/paradisehuman/emberkv

ember set lang rust       # data goes to ./ember-data, or use --dir
ember get lang
ember delete lang
ember stats
ember compact
```

As a server:

```sh
ember serve                                   # 127.0.0.1:6379, fsync on every write
ember serve --addr 127.0.0.1:7000 --sync 1s   # faster, may lose the last second

ember --connect 127.0.0.1:6379 set lang rust
redis-cli set lang rust
```

It supports `GET`, `SET`, `DEL`, `EXISTS`, `DBSIZE`, `PING`, `ECHO`, `INFO` and
`QUIT`, plus its own `COMPACT`. There is no authentication, so only listen on
addresses you trust.

As a library:

```rust
let store = emberkv::Store::open("my-data")?;
store.set(b"lang", b"rust")?;
assert_eq!(store.get(b"lang")?.as_deref(), Some(&b"rust"[..]));
```

## Architecture

```mermaid
flowchart LR
    client["Clients"] -->|"Redis protocol"| conn["One Tokio task<br/>per connection"]
    cli["ember get / set"] --> store
    conn --> store["Store"]
    conn -->|"wait until durable"| committer["Committer"]
    committer -->|"one fsync for all"| active

    store -->|"look up"| index["Index in memory<br/>key → segment, offset, length"]
    store -->|"append"| active["Active segment"]
    index -.->|"one read"| active
    index -.-> sealed["Sealed segments<br/>(never change)"]
    active -->|"when full"| sealed
    sealed -->|"compaction"| merged["Merged segment"]
```

A write appends a record to the active segment and points the index at it. A read
looks up the position in the index and does a single disk read. Opening a store
replays the log to rebuild the index. This design is known from
[Bitcask](https://riak.com/assets/bitcask-intro.pdf).

A segment file is a 20-byte header followed by records:

```text
| crc32 (4) | kind (1) | key length (4) | value length (4) | key | value |
```

| File | What it does |
|---|---|
| [`src/record.rs`](src/record.rs) | Encoding and checking a single record |
| [`src/segment.rs`](src/segment.rs) | A log file: reading, writing, scanning |
| [`src/store.rs`](src/store.rs) | The engine: index, recovery, group commit, compaction |
| [`src/repair.rs`](src/repair.rs) | Rescuing data from damaged files |
| [`src/resp.rs`](src/resp.rs) | The Redis protocol |
| [`src/server.rs`](src/server.rs), [`src/client.rs`](src/client.rs) | Both ends of the TCP connection |

## Design decisions

**A torn tail is trimmed, other damage is an error.** A crash can only leave a
half-written record at the very end of the newest segment. That one was never
confirmed, so it is cut off. If valid records follow the damage, or if it is in an
older segment, something else went wrong. The store then refuses to open instead of
silently dropping data, and `ember repair` rescues what is intact after making a
backup.

**Checksums include the record's position.** Without that, a value that contains the
bytes of another record could be mistaken for a real one when searching for valid
data after a damaged spot.

**Compaction has one atomic step and no manifest file.** The merged segment is marked
"ignore everything older than me" and renamed into place. Before the rename, the old
files count. After it, the new one does, even if the crash comes before the old files
are deleted. This also makes it safe to drop deletion markers.

**Newer data is synced before older versions are deleted.** A record is garbage once a
newer version exists. But if that version has not reached the disk yet, deleting the
old one and then losing power would lose both.

**A failed fsync stops all writes.** The kernel may discard the data and report success
the next time, so retrying could lose confirmed writes. The store stays readable, and
reopening it recovers what is really there.

**Concurrent writers share fsyncs.** One thread syncs for everyone who is waiting. The
server does the same across connections, and a reply is never sent before its write is
durable.

### Limits

- All keys must fit in memory. Values don't have to.
- Startup reads the whole log, about 0.5 s for 258 MB.
- Compaction rewrites all live data each time, and needs disk space for a second copy.
- Unix only (tested on macOS; CI also covers Linux).
- No expiry, transactions, authentication or replication.

## Benchmarks

Apple M1 Pro, 16 GB, internal SSD, macOS 27.3, Rust 1.100.1. Keys are 16 bytes and
values 100 bytes. These are single runs. Repeating them gives results that differ by
around 20%, and by more for durable writes.

**Engine** (`cargo bench --bench engine`)

| | ops/s | p50 | p99 |
|---|--:|--:|--:|
| Durable set, 1 thread | 157 | 6.4 ms | 9.7 ms |
| Durable set, 16 threads | 1,779 | 8.3 ms | 19.3 ms |
| Durable set, 64 threads | 6,520 | 8.9 ms | 23.4 ms |
| Set without fsync, 1 thread | 394,318 | 2.2 µs | 6.3 µs |
| Get, 1 thread | 823,413 | 1.2 µs | 2.0 µs |
| Get, 4 threads | 1,558,455 | 2.0 µs | 6.0 µs |
| Get, 8 threads | 1,098,851 | 6.8 µs | 12.8 µs |

Durable writes are limited by the SSD: on macOS, Rust's `sync_data` asks the drive to
empty its own cache, which takes about 5 ms. Reads come from the operating system's
cache here. Recovering 258 MB took 0.52 s and compacting it 0.97 s.

**Server** (`cargo bench --bench server`), with the clients on the same machine

| | commands/s | p50 | p99 |
|---|--:|--:|--:|
| GET, 50 clients | 104,664 | 476 µs | 780 µs |
| GET, 50 clients, 16 per round trip | 494,002 | 1.4 ms | 4.2 ms |
| SET, 50 clients, fsync every second | 46,607 | 852 µs | 4.8 ms |
| SET, 50 clients, fsync always | 3,503 | 13.4 ms | 26.4 ms |
| SET, 200 clients, fsync always | 9,839 | 19.1 ms | 48.4 ms |

With 16 commands per round trip, latency is for the whole batch.

### What worked

| Change | Before | After |
|---|--:|--:|
| Sharing fsyncs, 64 threads | 187/s, p99 2.3 s | 5,561/s, p99 49 ms |
| Letting a group fill up first, 64 threads | 4,690/s | 7,350/s |
| The same with 16 threads | 1,385/s | 2,390/s |

The last two are averages of four alternating runs. When an fsync finishes, all its
writers start their next write at once. Syncing right away leaves most of them
behind, so the leader now waits until the group is as large as the last one, for at
most 1 ms.

### What didn't work

Most of these can be reproduced with `cargo bench --bench experiments`.

**Splitting up the index lock.** Reads get slower from 4 to 8 threads, and the single
lock around the index looked like the obvious culprit. Splitting it into 64 changed
nothing: 1.03M reads/s instead of 1.05M. It turned out that 8 threads that only read
the file, with no index or lock at all, also stop at 1.00M. The limit is in the
operating system, so the simple lock stayed.

**A fixed delay before each fsync.** Waiting 1 ms for more writes doubled the
throughput of 64 threads (3,915 → 8,019/s in isolation), but cost a single writer 23%
(177 → 137/s). At 5 ms, only the largest group still gained anything. The
adaptive wait described above gets the gain without the cost.

**Moving disk access off the async threads.** The usual advice for Tokio is to wrap
blocking calls in `spawn_blocking`. For 50 clients that cut GETs from 104,664 to
36,776/s, and `block_in_place` to 34,931/s. Reading cached data takes about a
microsecond, much less than handing it to another thread. So only fsyncs and
compactions are moved. The price: a read that really has to wait for the disk holds up
other connections on the same thread. (Measured by temporarily changing the server.)

**Not done: buffering writes in memory.** Collecting records before passing them to the
system is over 20 times faster (479,284 → 9,733,662/s). But then even a crash of just
the process would lose writes, which `--sync never` currently survives.

## Tests

```sh
cargo test
```

Besides the usual cases, the tests

- cut the log at every byte of its last records and check what is recovered,
- flip every single bit of a record and check that it is noticed,
- compare random operations, compactions and restarts with a plain `HashMap`,
- kill a busy server with `kill -9`, eight times in a row, and look for every
  confirmed write,
- simulate a failing fsync, and crashes in the middle of a compaction.

What they can't do is cut the power. `kill -9` leaves the operating system's cache
intact, so surviving a power cut rests on the fsync logic, not on a test.

## License

[MIT](LICENSE)
