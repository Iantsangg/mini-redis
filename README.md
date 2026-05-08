# Mini Redis

Mini Redis is a Redis-inspired in-memory database server written in modern C++20. It is intentionally small enough to study end to end, but it includes the systems pieces that make Redis-style infrastructure interesting: TCP networking, concurrent clients, typed storage, TTL expiration, persistence snapshots, tests, and benchmark tooling.

Mini Redis is an educational, local-only project. It is designed for loopback development and code study, not for exposure to untrusted networks. The server has no authentication, authorization, TLS, ACLs, or production hardening.

## Features

- C++20 and CMake build system
- POSIX TCP server on macOS, defaulting to `127.0.0.1:6379`
- Two server modes:
  - `threaded`: thread-per-client architecture
  - `evented`: nonblocking `poll(2)` event loop
- Redis-like line protocol for commands and RESP-style responses
- Quoted string parsing with simple escapes
- Thread-safe in-memory store using `std::shared_mutex`
- Typed values with `std::variant<std::string, std::deque<std::string>>`
- Strings, counters, and lists
- TTL expiration with lazy cleanup and a background cleanup thread
- Snapshot persistence with a compact custom binary format
- Assert-based test suite covering parser, commands, TTL, persistence, and concurrent access
- Benchmark client with throughput and p50/p95/p99 latency reporting

## Architecture

```text
TCP clients
    |
    v
+---------------------+        +----------------------+
| ThreadedServer      |        | EventedServer        |
| one thread/client   |        | nonblocking poll loop|
+----------+----------+        +----------+-----------+
           |                              |
           +--------------+---------------+
                          v
                 +-----------------+
                 | Command Parser  |
                 +--------+--------+
                          v
                 +-----------------+
                 | CommandExecutor |
                 +--------+--------+
                          v
     +--------------------+--------------------+
     | Thread-safe Store                       |
     | strings, lists, TTL metadata            |
     +--------------------+--------------------+
                          |
                          v
                 +-----------------+
                 | Snapshot I/O    |
                 | custom binary   |
                 +-----------------+
```

The server owns a `Store` and a `CommandExecutor`. The parser turns each newline-delimited client command into tokens, including quoted values like `SET title "hello world"`. The executor validates arity and types, then calls the store. The store protects the keyspace with `std::shared_mutex`, using shared locks for read-oriented paths and unique locks for mutation, lazy expiration, and snapshot creation.

Persistence is intentionally separated from store semantics. `SAVE` asks the store for a snapshot that excludes expired keys, then `SnapshotPersistence` writes typed records and remaining TTL metadata to disk. `LOAD` rebuilds the store from that snapshot with fresh expiration deadlines.

The snapshot file path is configured by the server operator with `--snapshot`. Clients cannot provide snapshot paths in `SAVE` or `LOAD`.

## Build

```bash
cmake -S . -B build
cmake --build build -j
```

This produces:

- `build/mini_redis`
- `build/mini_redis_tests`
- `build/mini_redis_benchmark`

## Run

Thread-per-client mode:

```bash
./build/mini_redis --mode threaded --port 6379
```

Evented nonblocking mode:

```bash
./build/mini_redis --mode evented --port 6379
```

Useful options:

```bash
./build/mini_redis \
  --host 127.0.0.1 \
  --port 6379 \
  --mode threaded \
  --snapshot mini_redis.snapshot
```

Stop the server with `Ctrl-C`.

## Protocol

Commands are newline-delimited text:

```text
COMMAND arg1 arg2
SET greeting "hello world"
```

Whitespace separates tokens. Single and double quotes are supported for values containing spaces. Basic escapes are supported inside quoted strings: `\n`, `\r`, `\t`, `\\`, `\"`, and `\'`.

Responses use a small RESP-compatible subset:

- Simple string: `+OK\r\n`
- Error: `-ERR message\r\n`
- Integer: `:42\r\n`
- Bulk string: `$5\r\nhello\r\n`
- Null bulk string: `$-1\r\n`
- Array of bulk strings: `*2\r\n$3\r\none\r\n$3\r\ntwo\r\n`

## Commands

| Command | Description |
| --- | --- |
| `PING` | Returns `PONG` |
| `SET key value` | Stores a string and clears any existing TTL |
| `GET key` | Returns a string or null if missing |
| `DEL key` | Deletes a key, returning `1` or `0` |
| `EXISTS key` | Returns `1` if present and not expired |
| `EXPIRE key seconds` | Sets TTL, returning `1` if the key exists |
| `TTL key` | Returns remaining seconds, `-1` without TTL, `-2` missing/expired |
| `INCR key` | Increments an integer string, creating it from `0` if missing |
| `DECR key` | Decrements an integer string, creating it from `0` if missing |
| `LPUSH key value` | Pushes to the front of a list, returning list length |
| `RPOP key` | Pops from the back of a list |
| `LRANGE key start stop` | Returns an inclusive list range, supporting negative indexes |
| `SAVE` | Writes a snapshot to the configured server snapshot path |
| `LOAD` | Loads a snapshot from the configured server snapshot path |
| `QUIT` | Closes the client connection |

Wrong-type operations return:

```text
-WRONGTYPE Operation against a key holding the wrong kind of value
```

## Examples

```bash
printf 'PING\nSET greeting "hello systems"\nGET greeting\nINCR hits\nQUIT\n' | nc -w 1 127.0.0.1 6379
```

Example output:

```text
+PONG
+OK
$13
hello systems
:1
+OK
```

Lists:

```bash
printf 'LPUSH jobs first\nLPUSH jobs second\nLRANGE jobs 0 -1\nQUIT\n' | nc -w 1 127.0.0.1 6379
```

Snapshot persistence:

```bash
printf 'SET durable yes\nSAVE\nQUIT\n' | nc -w 1 127.0.0.1 6379
printf 'LOAD\nGET durable\nQUIT\n' | nc -w 1 127.0.0.1 6379
```

## Tests

```bash
ctest --test-dir build --output-on-failure
```

The test suite covers:

- Command parsing, including quoted strings and malformed input
- `SET`, `GET`, `DEL`, `EXISTS`
- Wrong-type errors
- `EXPIRE`, `TTL`, and lazy expiration
- `INCR` and `DECR`
- `LPUSH`, `RPOP`, `LRANGE`
- `SAVE` and `LOAD` persistence
- Concurrent increments against the shared store

## Benchmarks

Start a server:

```bash
./build/mini_redis --mode threaded --port 6380 --snapshot build/threaded.snapshot
```

Run a mixed workload:

```bash
./build/mini_redis_benchmark \
  --port 6380 \
  --ops 5000 \
  --clients 8 \
  --set-ratio 50 \
  --keyspace 1000
```

Benchmark options:

- `--ops`: total operations
- `--clients`: concurrent client connections
- `--set-ratio`: percentage of operations that are `SET`; the rest are `GET`
- `--keyspace`: number of benchmark keys
- `--host`, `--port`: server target

Example local run on this machine:

| Mode | Ops | Clients | Throughput | Avg Latency | p50 | p95 | p99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| threaded | 5,000 | 8 | 114,294 ops/sec | 68.1 us | 66.0 us | 104.4 us | 136.0 us |
| evented | 5,000 | 8 | 109,328 ops/sec | 68.0 us | 65.9 us | 134.4 us | 185.6 us |

Benchmark results vary with machine load, compiler settings, and OS scheduling. These numbers are best read as a local comparison and regression signal, not as a formal Redis comparison.

## Design Tradeoffs

- The command protocol is intentionally simpler than full RESP input parsing. This keeps the parser readable while still supporting practical quoted values and RESP-style output.
- The threaded server is the correctness-first implementation. It is easy to reason about and pairs naturally with the thread-safe store.
- The evented server demonstrates nonblocking socket handling with `poll(2)`, but command execution is still synchronous inside the event loop.
- `SAVE` takes a consistent snapshot under store locking. This is simple and correct, though large datasets would pause writers during snapshot construction.
- TTL uses `std::chrono::steady_clock` internally. Snapshots store remaining TTL seconds, then rebuild fresh deadlines on `LOAD`.

## Limitations

- Input is line-oriented and not full Redis RESP.
- Educational/local-only server; do not expose it to untrusted networks.
- No authentication, TLS, clustering, replication, transactions, or pub/sub.
- Persistence is snapshot-only; there is no append-only log.
- `SAVE` and `LOAD` are blocking operations.
- The evented server uses one event loop and does not shard command execution across worker threads.
- Benchmarking is intentionally lightweight and does not include pipelining.

## Future Work

- Full RESP request parsing and pipelined command support
- Append-only file persistence and recovery
- Incremental or copy-on-write snapshotting
- Multi-key operations and richer Redis command coverage
- Config file support
- Fuzz tests for parser and snapshot loading
- CI workflow with sanitizers
- More rigorous benchmark scenarios with large values and long-running workloads
