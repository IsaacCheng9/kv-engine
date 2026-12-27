# KV Engine

[![Test](https://github.com/IsaacCheng9/kv-engine/actions/workflows/test.yml/badge.svg)](https://github.com/IsaacCheng9/kv-engine/actions/workflows/test.yml)

A C++23 LSM-tree key-value store with write-ahead logging and a gRPC API
supporting point operations and server-streaming range scans.

Modelled on a small subset of LevelDB and RocksDB, with the LSM-tree design from
O'Neil et al. (1996). WAL replay recovers from process crashes, except after an
incomplete flush or compaction, and nothing guarantees recovery from power loss
– see [Known Limitations](#known-limitations).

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
  as files are read with the same toolchain and standard library version that
  wrote them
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
  crash or write error (such as a full disk) part-way through a flush leaves a
  partial `sstable_0_*.dat` file. This can stop the engine reopening, even after
  a clean shutdown, until the file is deleted. Deleting it is safe, as its data
  is still in the WAL or a later SSTable
- **Compactions are not atomic** – there is no manifest recording which files
  are live. A crash part-way through a merge can leave a `compact_tmp_*.dat`
  file that the next compaction appends to, which can corrupt its output, so
  delete these files before reopening
- **No SSTable checksums** – a truncated or malformed file is rejected with an
  error, but a corrupted key, value, or Bloom filter bit can go unnoticed
- **SSTables are not portable** – Bloom filters persist bits derived from
  `std::hash`, which can differ between standard libraries and versions. Reading
  a file with a different one can report existing keys as missing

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

| Workload            |    Throughput | Latency (p50) | Notes                                            |
| ------------------- | ------------: | ------------: | ------------------------------------------------ |
| Memtable read       |  2.6M ops/sec |       0.33 µs | Hot in-memory path                               |
| SSTable read        |  114k ops/sec |       8.54 µs | Cached reader + range pruning, sequential keys   |
| Negative lookup     |   73k ops/sec |      13.58 µs | Range pruning only, Bloom filter never reached   |
| Write (`put`)       |   16k ops/sec |         42 µs | macOS `fsync` on the WAL, not power-loss durable |
| gRPC unary read     |  7.3k ops/sec |        130 µs | Memtable read over loopback                      |
| gRPC streaming scan | 117k rows/sec |    8.5 µs/row | 500 rows from the memtable, no SSTables          |

These numbers are narrower than they look:

- **Writes** – `fsync` on macOS does not flush the drive's cache. In a separate
  check on an M5 Max, the same append with `F_FULLFSYNC` took about 3 ms, which
  would cap power-loss-durable writes at around 330 puts/sec
- **SSTable reads and negative lookups** – keys are inserted in order, so
  SSTable ranges never overlap. Range pruning rejects every file on a miss, and
  every file but the one holding the key on a hit, so the Bloom filter never
  rules anything out
- **Cost per SSTable** – pruning a file is not free. `get()` still formats its
  path and does a hash lookup, at roughly 80 ns per SSTable on an M5 Max. A miss
  pays this for every file, which is why it is slower than a hit
- **Scans** – all 500 keys fit in the memtable. On an M5 Max, reading 500 rows
  from a 20k-key store with 11 SSTables took about 16 ms, against 28 µs for the
  same rows from the memtable alone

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
(catches signed overflow, null dereferences, etc.). Any finding from either
aborts the process, so the test fails.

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
CI runs both ASan and TSan builds on pull requests and pushes to `main`.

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

Server-streaming pays the cost of setting up and completing a call once per
stream rather than once per row. Over loopback, `grpc_scan` measures **about
8.5 µs per row, against about 130 µs for a unary `Get`** – roughly 15x less.

That ratio is mostly transport overhead, because both benchmarks read only from
the memtable. A scan over SSTables adds the cost of opening and reading every
file. It also compares streaming with one call per row, not with a paginated
unary API, which would spread the call overhead across rows too.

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
- **get_sstable** – reads of sequentially inserted keys, served almost entirely
  from SSTables. Range pruning skips every file except the one holding the key,
  then an in-memory binary search locates the entry
- **get_miss** – lookups for keys past the inserted range (`key_000000250000`
  onwards). Range pruning rejects every file, so this measures the cost of
  walking the file list rather than the Bloom filter
- **mixed_50_50** – 50% reads / 50% writes on random keys, with deterministic
  selection. The only scenario with overlapping SSTable ranges, so the only one
  where the Bloom filter can rule files out
- **crash_recovery** – time to reopen an engine with 5,000 entries in its WAL,
  after a clean shutdown rather than a real crash. Use the p50 (16.5 ms): the
  reported 4 ops/sec also counts the 100k `put` calls that populate the WAL
- **scan** – direct in-process range scan. Each op drains 500 sorted
  `(key, value)` pairs from a 64 MiB memtable into a vector. No SSTables exist,
  so it does not exercise the k-way merge across files
- **grpc_put** / **grpc_get_memtable** / **grpc_scan** – same workloads as
  `put`, `get_memtable`, and `scan` but issued through the gRPC client to a
  loopback server. Difference vs the direct-call rows is the gRPC +
  serialisation tax (per-call for unary, per-row for streaming `scan`)
