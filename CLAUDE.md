# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

emberkv is a persistent key-value store in the style of Bitcask: an append-only log plus an in-memory index. It is a library (`emberkv`), a CLI and a Redis-compatible server (both in the `ember` binary). Unix only.

## Commands

```sh
cargo test --locked                                  # everything, including doctests
cargo test --test recovery                           # one integration test file
cargo test --test recovery a_zero_filled_tail        # one test, by name substring
cargo test --lib record::                            # unit tests of one module

# CI also requires these to pass:
cargo fmt --check
cargo clippy --all-targets --locked -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --locked

cargo run -- --dir /tmp/data serve --addr 127.0.0.1:7000
cargo bench --bench engine                           # or: server, experiments
```

CI runs the tests on Linux and macOS, and a separate job drives the release binary with the real `redis-cli` and `redis-benchmark`. `unsafe` code is forbidden in `Cargo.toml`.

## Architecture

Layers, bottom up: `record.rs` (encoding one record) → `segment.rs` (one log file, and `Builder` for publishing a file atomically) → `store.rs` (index, recovery, group commit, compaction) → `server.rs` / `bin/ember.rs`. `resp.rs` is shared by `server.rs` and `client.rs`. `repair.rs` works on segments directly, without a `Store`.

### Engine (`store.rs`)

`Store` is a handle around `Arc<Core>`. It owns the background threads (`ember-compact`, `ember-sync`) and joins them on drop.

- **Locks:** the order is `compaction`, then `writer`, then `state`. `group` is never held while taking another lock. `state` is separate from `writer` so that reads never wait for disk writes, and `get` releases it before touching the disk.
- **Writing is two steps:** `set_nowait` / `delete_nowait` append and return a `Ticket`; `commit(ticket)` waits until that write, and all earlier ones, are as durable as the `SyncPolicy` demands. `set` and `delete` do both.
- **Group commit** (`make_durable`): one waiting thread becomes the leader and runs a single fsync for everyone.

### Invariants that span files

- **Record checksums cover the record's position** (segment id and offset), which is not stored. Records can't be copied between places as raw bytes; they have to be re-encoded, as `Builder::append` does.
- **Only the newest segment may have a torn tail.** `rotate` fsyncs a segment before sealing it, so `recover` trims damage only at the end of the newest segment with no valid record after it, and reports anything else as `Error::Corrupt`. Never make recovery drop data silently; that is the job of the explicit `repair`.
- **Segment ids are consecutive.** They start at 1 or at a compacted segment, and a gap is reported as corruption.
- **Compaction switches over with one rename.** The merged segment takes the id of the newest segment it replaces, and its `compacted` flag means "ignore every lower id". There is no manifest. Newer data must be flushed before old segments are deleted.
- **A failed fsync poisons the store.** All later writes return `Error::Poisoned` and the fsync is never retried; reads keep working.
- **The on-disk format is pinned** by `layout_is_stable` in `record.rs`. Changing it makes existing files unreadable.

### Server (`server.rs`)

There is one Tokio task per connection. It executes all complete commands in its buffer with the `_nowait` methods, waits for one commit covering the batch, and only then sends the replies. The commit goes through `Committer`, a single task that calls the blocking `Store::commit` once for all waiting connections.

Reads and appends run directly on the async threads on purpose: `spawn_blocking` made GETs about three times slower. Commits and `COMPACT` go through `blocking()`. The README sections "What worked" and "What didn't work" list other alternatives that were measured and rejected; check them before optimizing.

A new command goes in `execute`, including its list of names for the "wrong number of arguments" error. If the CLI should offer it too, it also needs a `Client` method and an entry in the `Kv` trait in `bin/ember.rs`, which hides whether `--connect` is used.

The `name:value` lines from `Stats`' `Display` are also the `INFO` reply and are parsed by the CLI.

CLI exit codes: 0 for success, 1 for "key not found", 2 for errors.

## Tests

- `tests/common/mod.rs` has the shared helpers. `fast()` turns fsync off; use it unless the test is about durability.
- Set a small `max_segment_bytes` (e.g. 1024) to get several segments, and `auto_compact: false` when the test calls `compact` itself.
- Durability is checked by counting `stats().fsyncs`. A failing disk is simulated with `Segment::fail_sync`, which only exists under `cfg(test)`, so those tests must be unit tests inside the crate.
- `tests/model.rs` compares random operations with a `HashMap`; `tests/crash.rs` runs `kill -9` on a real server. Neither can simulate a power cut.
