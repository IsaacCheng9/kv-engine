# KV Engine

[![Test](https://github.com/IsaacCheng9/kv-engine/actions/workflows/test.yml/badge.svg)](https://github.com/IsaacCheng9/kv-engine/actions/workflows/test.yml)

A C++23 LSM-tree key-value store with write-ahead logging and a gRPC API
supporting point operations and server-streaming range scans.

Modelled on a small subset of LevelDB and RocksDB, with the LSM-tree design from
O'Neil et al. (1996). WAL replay recovers from process crashes, except part-way
through a flush or compaction, and nothing guarantees recovery from power loss –
see [Known Limitations](#known-limitations).

## Key Features

- **Write-ahead logging** – every write is logged before it is acknowledged and
  replayed on startup. Replay verifies a CRC32 per record and checks lengths
  before allocating. At the first corrupt record, it truncates the log back to
  the last valid one, discarding everything after it
- **Bounded records** – keys over 1 MiB and values over 64 MiB are rejected with
  `std::invalid_argument`. The gRPC server applies lower limits of 64 KiB and
  1 MiB
- **Single-writer directory lock** – `Engine` holds an exclusive `flock` on
  `<data_dir>/LOCK`, so opening the same directory twice, from one process or
  two, throws `kv::DirectoryInUseError`
- **Sorted in-memory memtable** – `std::map`-backed structure with
  `std::shared_mutex` for concurrent reads and exclusive writes
- **SSTable persistence** – sorted, immutable on-disk files with index blocks
  and footer for efficient point lookups
- **Multi-level reads** – memtable first, then SSTables from newest to oldest
  with first match winning and tombstone semantics for deletes
- **L0-to-L1 compaction** – once four L0 SSTables accumulate, a background
  thread merges them into a new L1 file with fine-grained locking, so reads and
  flushes continue during compaction
- **SSTable reader cache** – parsed readers stay resident for each file's
  lifetime and serve concurrent `get()` callers via positioned reads,
  eliminating per-lookup open and index-parse cost
- **Per-SSTable Bloom filter** – probabilistic membership test consulted before
  the binary search on `get()`, short-circuiting lookups for keys that are not
  in the file. Targets a 1% false positive rate, with no false negatives as long
  as files are read by the same standard library that wrote them
- **Key range pruning** – cached min/max keys let `get()` skip SSTables whose
  key range cannot contain the lookup key, avoiding the Bloom check and binary
  search entirely
- **gRPC API** – `Put` / `Get` / `Delete` as unary RPCs and `Scan` as
  server-streaming, with snapshot semantics isolating in-flight scans from
  concurrent writes, flushes, and compactions

## Known Limitations

### Durability

- **No power-loss guarantee** – the data directory is never synced after files
  are created, renamed, or deleted, so those changes can be lost or reordered.
  On macOS, `fsync` also leaves data in the drive's cache, which only
  `F_FULLFSYNC` flushes
- **Flushes are not atomic** – SSTables are written under their final name. A
  crash part-way through a flush can stop the engine reopening until the partial
  file is deleted, although the WAL still holds its data
- **Compactions are not atomic** – there is no manifest recording which files
  are live. A crash part-way through a merge can leave a `compact_tmp_*.dat`
  file that the next compaction appends to, which can corrupt its output, so
  delete these files before reopening
- **No SSTable checksums** – only the WAL detects corruption
- **SSTables are not portable** – Bloom filters persist bits derived from
  `std::hash`, which differs between standard libraries. Reading a file with a
  different one can report existing keys as missing

### Scaling

- **L1 is never compacted** – L1 files can overlap, their number grows without
  limit, and tombstones and the values they shadow in other L1 files are kept
  forever
- **One open file descriptor per SSTable** – at the process limit, writes throw,
  or the process aborts if the compaction thread hits it first
- **Every key is held in memory** – each SSTable's full index stays resident
- **Scans are expensive to start** – `scan()` copies the memtable and opens a
  fresh reader for every SSTable while holding `state_mutex_`, which blocks
  flushes and compactions from publishing. It then reads each file from the
  beginning to reach `start_key`

## Performance

Measured on M1 Max in Release build. Full numbers in
[`docs/2026_05_05_grpc_with_scan_baseline.txt`](docs/2026_05_05_grpc_with_scan_baseline.txt).

| Workload            |     Throughput | Latency (p50) | Notes                                                            |
| ------------------- | -------------: | ------------: | ---------------------------------------------------------------- |
| Memtable read       |   2.6M ops/sec |       0.33 µs | Hot in-memory path                                               |
| SSTable read        |   114k ops/sec |       8.54 µs | Cached reader + Bloom filter + range pruning                     |
| Negative lookup     |    73k ops/sec |      13.58 µs | All read-path optimisations short-circuit                        |
| Write (`put`)       |    16k ops/sec |         42 µs | `fsync`-bound on the WAL                                         |
| gRPC unary read     |   7.3k ops/sec |       ~130 µs | Loopback overhead vs direct in-process call                      |
| gRPC streaming scan | ~117k rows/sec |   ~8.5 µs/row | ~15x amortisation vs unary (HTTP/2 framing paid once per stream) |

## Architecture

```mermaid
flowchart TD
    client[Client] -->|Put / Get / Delete / Scan| grpc[gRPC Server]
    grpc -->|engine API| engine[Engine]
    engine -->|writes| wal[Write-Ahead Log]
    engine -->|writes / reads| memtable[Memtable<br/>sorted in-memory]
    engine -->|scan creates| snapshot[Scan Snapshot<br/>memtable copy + SSTable readers]
    memtable -->|flush when full| l0[L0 SSTables<br/>overlapping key ranges]
    l0 -->|background compaction| l1[L1 SSTables<br/>merged from L0, may overlap]
    engine -.point reads.-> l0
    engine -.point reads.-> l1
    snapshot -.range reads.-> l0
    snapshot -.range reads.-> l1
    wal -.replay on startup.-> memtable
```

## Build

Requires a C++23 compiler with `<print>` support – GCC 14+, a Clang toolchain
with libc++ 19+, or Apple Clang 16+ (Xcode 16+).

Also requires gRPC and Protobuf:

- macOS: `brew install grpc protobuf`
- Ubuntu/Debian:
  `sudo apt-get install libgrpc++-dev libprotobuf-dev protobuf-compiler-grpc`

```bash
cmake -B build -DSANITISE=ON
cmake --build build
```

## Run Tests

```bash
cd build && ctest --output-on-failure
```

The default `-DSANITISE=ON` build enables **AddressSanitizer** (catches
use-after-free, buffer overflows, leaks) and **UndefinedBehaviorSanitizer**
(catches signed overflow, null dereferences, etc.).

### ThreadSanitizer

ASan and TSan can't be enabled at the same time, so TSan gets its own build
directory. Use it whenever changing code that runs across multiple threads
(background compaction, concurrent writes, locking):

```bash
cmake -B build_tsan -DCMAKE_BUILD_TYPE=Debug \
  -DCMAKE_CXX_FLAGS="-fsanitize=thread -fno-omit-frame-pointer -g" \
  -DCMAKE_EXE_LINKER_FLAGS="-fsanitize=thread"
cmake --build build_tsan
cd build_tsan && ctest --output-on-failure
```

Single-threaded tests pass green even when there are races that only appear
under real contention – run the concurrency tests under TSan to flush those out.
Both ASan and TSan builds run on every push in CI.

## gRPC Server

The engine is exposed over a gRPC API for remote client access. Service methods:
`Put` / `Get` / `Delete` (unary) and `Scan` (server-streaming, range scans).
Schema lives in `proto/kv/v1/kv.proto`.

### Run

```bash
./build/kv_engine_server --data-dir /path/to/data --port 50051
```

The server creates `--data-dir` if it doesn't exist and serves on
`localhost:port`, where the port must be 1–65535. It exits with an error if the
port or data directory is already in use rather than sharing it with another
server. `SIGINT` and `SIGTERM` trigger a graceful shutdown with a 5-second
deadline for in-flight RPCs.

### Client Usage

```cpp
#include "grpc_client.hpp"
#include <print>

kv::KvStoreClient client("localhost:50051");

client.put("apple", "fruit");
auto value = client.get("apple"); // std::optional<std::string>
if (value) {
  std::println("apple = {}", *value);
}

client.remove("apple");

// Server-streaming range scan: [start_key, end_key), limit 0 = unbounded.
auto pairs = client.scan("a", "z", 0);
for (const auto &[k, v] : pairs) {
  std::println("{} = {}", k, v);
}
```

`get()` returns `std::nullopt` if the key is absent or has been deleted. All
methods throw `kv::KvStoreError`, a `std::runtime_error` whose `code()` returns
the gRPC status code, so callers can distinguish `DEADLINE_EXCEEDED` and
`UNAVAILABLE` from rejected requests. Each RPC has a 5-second deadline by
default – pass a different `std::chrono::milliseconds` as the constructor's
second argument to change it. For `scan()`, the deadline covers the whole
stream.

`scan()` returns a snapshot – concurrent writes / flushes / compactions during
the scan don't change what it yields. Tombstones are collapsed and shadowed
older versions of a key are discarded; the caller sees only the newest live
value per key in `[start_key, end_key)` order.

### Why Server-Streaming for `Scan`

Streaming RPCs amortise gRPC overhead: `grpc_scan` measures **~8.5 µs per row vs
~130 µs per unary call.** Server-streaming pays the HTTP/2 framing cost once per
stream rather than once per row, so the **per-operation gRPC tax shrinks ~15x
for range queries.** This is the argument for using server-streaming `Scan` over
a cursor-based unary API for `Scan`-shaped workloads.

## Benchmarks

Benchmarks are built into a separate binary via an opt-in CMake flag, using a
release build with `-O3 -DNDEBUG` so sanitiser overhead doesn't skew the
numbers.

```bash
cmake -B build_bench -DBENCHMARK=ON -DCMAKE_BUILD_TYPE=Release
cmake --build build_bench
./build_bench/kv_engine_benchmark
```

To save the results to a file while still seeing progress in the terminal:

```bash
cmake -B build_bench -DBENCHMARK=ON -DCMAKE_BUILD_TYPE=Release
cmake --build build_bench
./build_bench/kv_engine_benchmark | tee docs/YYYY_MM_DD_label.txt
```

Use a date-prefixed filename and a label describing the milestone (e.g.
`2026_04_13_baseline.txt`, `2026_04_20_post_bloom_filter.txt`). Results are
stored as `.txt` so the log lines render as-is; the markdown table in the output
can still be copy-pasted into PR descriptions for feature-level improvement
comparisons.

### Scenarios

- **put** – pure write throughput on a small memtable (forces frequent flushes).
  Dominated by `fsync` cost on the WAL
- **get_memtable** – reads served entirely from the memtable (no disk I/O).
  Best-case read path
- **get_sstable** – reads served from SSTables on disk. Each level is scanned
  from newest to oldest; key range pruning skips files that can't contain the
  key, the Bloom filter short-circuits files whose filter rules the key out, and
  an in-memory binary search locates the entry in the remaining candidates
- **get_miss** – negative lookups for keys that were never inserted. Queries use
  indices past the inserted range (`key_000000250000`...) so they share the
  `"key_000000"` prefix with stored keys, exercising key range pruning and the
  Bloom filter against a realistic miss workload rather than trivially-rejected
  keys
- **mixed_50_50** – 50% reads / 50% writes with deterministic key selection.
  Production-like workload
- **crash_recovery** – time to replay a populated WAL on engine startup. Each op
  populates a fresh WAL, destroys the engine, and times the reopen. Measures the
  cost of the durability guarantee after a simulated crash
- **scan** – direct in-process range scan over a populated engine. Each op
  drains 500 sorted `(key, value)` pairs into a vector via the `ScanIterator`'s
  k-way merge across memtable + SSTables. Measures per-row iteration cost with
  no transport overhead
- **grpc_put** / **grpc_get_memtable** / **grpc_scan** – same workloads as
  `put`, `get_memtable`, and `scan` but issued through the gRPC client to a
  loopback server. Difference vs the direct-call rows is the gRPC +
  serialisation tax (per-call for unary, per-row for streaming `scan`)
