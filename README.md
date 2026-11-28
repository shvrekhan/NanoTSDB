# NanoTSDB

A zero-dependency, JVM-based **Time-Series Storage Engine** engineered for **predictable write performance, crash consistency, and bounded tail latency (P99.9)**.

> **Engineering Thesis:** Explore how far deterministic, low-latency storage design can be pushed on Java 21 without hiding behind frameworks—by being explicit about memory layout (heap vs. off-heap), single-writer serialization, atomic manifest commits, safe `mmap` lifecycles, and compaction I/O isolation.

---

## Motivation

Modern time-series workloads are write-heavy and tail-latency sensitive. Conventional LSM-tree engines optimize for peak ingestion throughput while silently sacrificing determinism:

- **Unpredictable P99.9 write stalls** caused by unthrottled background compaction saturating disk I/O and OS dirty page caches.
- **GC pause amplification** from object-heavy write paths colliding with full memtables.
- **Hidden durability & safety hazards** in naive LSM implementations (torn writes, single-WAL async flush races, or unsafe eager `mmap` unmapping under concurrent reads).

NanoTSDB treats the JVM as a systems runtime to be reasoned about directly—zero runtime dependencies, explicit allocation budgets, and verifiable failure-mode invariants.

---

## Design Goals & Non-Goals

### Goals
- **Deterministic Write Path:** Single-writer serialization with bounded queues, group-commit WAL batching, and explicit backpressure.
- **Provable Crash Consistency:** Segmented WAL with CRC32C framing, monotonic sequence numbers (`seqNo`), and atomic `MANIFEST` commits.
- **GC-Aware Memory Layout:** Pluggable `MemTable` variants (`OnHeapMemTable` vs. true off-heap `ArenaOffHeapMemTable`) for controlled GC benchmarking.
- **Compaction Isolation:** Background flush and Time-Window Compaction (TWCS) decoupled from foreground reads/writes via I/O rate limiting.
- **Zero Runtime Dependencies:** Pure Java 21 (`NIO`, `FileChannel`, `mmap` / FFM). Benchmarks (`JMH`, `HdrHistogram`) and tests (`JUnit 5`) remain strictly outside runtime scope.

### Non-Goals
- Distributed consensus, replication, or sharding.
- SQL / PromQL query planners or high-cardinality inverted tag indexes.
- Dashboards, UIs, or ad-hoc analytics.

---

## Architecture Overview

### Data Flow (End-to-End Lifecycle)
1. **TCP Ingress (`ServerSocketChannel` + `Selector`):** Non-blocking line-protocol parser that routes mutations into a bounded ingress queue and dispatches read/scan operations off the selector loop.
2. **Single-Writer Serialization (`WriteProcessor`):** One dedicated thread drains incoming writes sequentially—eliminating write locks and enabling WAL group commits.
3. **Segmented WAL (`wal-{genId}.log`):** Append-only binary log with per-record checksums and configurable `fsync` policies (`EVERY_WRITE` / `PERIODIC` / `NONE`).
4. **Active & Immutable MemTables:** Sorted in-memory structures rotated atomically via `AtomicReference` CAS swap upon hitting `memtableMaxBytes`.
5. **Background Flush Worker:** Serializes frozen memtables into immutable on-disk SSTables (`.sst.tmp` -> `fsync` -> `ATOMIC_MOVE` -> `MANIFEST` commit) before retiring the old WAL segment.
6. **Versioned SSTables (`VersionSet` + `MANIFEST`):** Readers pin an immutable `Version` snapshot with reference counting so compaction never unmaps an active `MappedByteBuffer`.
7. **Isolated Compaction Worker:** Runs asynchronously (Size-Tiered / Time-Window Compaction) with K-way merge, `seqNo`-ordered deduplication, and paced disk I/O.

---

## Core Storage Primitives

| Component | Current Baseline (`v1.0`) | Target Hardening (`v2.0`) |
| :--- | :--- | :--- |
| **WAL** | Append-only `FileChannel`, CRC32, `seqNo`, configurable `fsync`, replay & truncation | 1:1 segmented WAL per memtable generation, pre-allocated segments, group-commit batching, CRC32C |
| **MemTable** | `OnHeapMemTable` (`ConcurrentSkipListMap`) + `OffHeapMemTable` (`DirectByteBuffer` values) | True zero-heap-allocation `ArenaOffHeapMemTable` (pooled off-heap slabs + offset SkipList) |
| **Metadata & Recovery** | Directory scan for `.sst` files + WAL tail replay | Append-only `MANIFEST` + atomic `CURRENT` swap + `dir.fsync()` + `RefCountedSSTable` (`VersionSet`) |
| **SSTable Format** | `[data][sparse index][bloom][footer + magic "NTSD"]`, `mmap` reads | 4–16 KB compressed blocks (Delta-of-Delta + Gorilla XOR), per-block CRC32C, `[minTs, maxTs]` + `seriesId` Bloom pruning |
| **Compaction** | Async Size-Tiered Compaction (STCS), K-way `PriorityQueue` merge | Pluggable `CompactionStrategy` adding **TWCS**, `O(1)` TTL expiry, and token-bucket `IoRateLimiter` |
| **Backpressure** | Single-writer queue decoupling | Bounded pre-allocated ring buffer + `maxImmutableMemtables` cap + `ERR_BACKPRESSURE` signaling |
| **Observability** | Lock-free `LongAdder` counters (throughput, hit/miss, bloom, flush/compaction stats) | Open-loop `HdrHistogram` latency CDFs (P50–P99.99) + write amplification & compaction stall metrics |

---

## Concurrency & Safety Model

- **Single-Writer Principle:** All WAL appends, sequence number assignments, and active memtable mutations run on one thread—zero mutex contention on the hot write path.
- **Lock-Free Read Path:** Concurrent readers inspect the active memtable, immutable memtable queue, and pinned SSTable `Version` snapshots without blocking writers.
- **Canonical Ordering & Deduplication:** Entries sort by `(seriesId ASC, timestamp ASC, seqNo DESC)`. Duplicate `(seriesId, timestamp)` writes resolve deterministically by highest `seqNo`.
- **Safe `mmap` Lifecycle (`v2.0`):** Every `READ`/`SCAN` pins the current `Version` (`retain()` / `release()`). Obsolete SSTables are unmapped and unlinked strictly when `refCount == 0`, preventing native JVM `SIGSEGV` crashes.

---

## Wire Protocol

NanoTSDB exposes a lightweight TCP line protocol on port `9091`:

```text
WRITE <seriesId> <timestamp_ms> <value>\n
READ  <seriesId> <timestamp_ms>\n
SCAN  <seriesId> <from_ms> <to_ms>\n
```

Planned `v2.0` operational commands: `FLUSH`, `STATS`, `HEALTH`.

---

## Quick Start

### Prerequisites
- Java 21 (LTS)
- Maven 3.9+

### Build & Run
```bash
# Build
mvn clean package -DskipTests

# Start TCP server (default port 9091)
java -jar target/nanotsdb-1.0-SNAPSHOT.jar
```

### Example Session
```bash
# Ingest a data point
echo "WRITE cpu.usage 1714000000000 72.5" | nc localhost 9091

# Point lookup
echo "READ cpu.usage 1714000000000" | nc localhost 9091

# Time-range scan
echo "SCAN cpu.usage 1714000000000 1714000060000" | nc localhost 9091
```

### Run Tests & Benchmarks
```bash
# Unit, integration, and crash-recovery tests
mvn test

# Run JMH microbenchmarks
mvn test-compile exec:java -Dexec.mainClass="org.openjdk.jmh.Main"
```

---

## Implementation Status & Engineering Roadmap

### Baseline Core (`v1.0` — Completed)
- [x] Append-only WAL with CRC32 integrity, `seqNo`, configurable `fsync`, replay, and truncation
- [x] Pluggable `MemTable` interface with `OnHeapMemTable` and `OffHeapMemTable` variants
- [x] Custom binary SSTable writer/reader with `mmap` zero-copy reads
- [x] Serializable Bloom Filter (FNV-1a + double-hashing) and Sparse Index binary search
- [x] Core `NanoDB` facade (`write`, `read`, `scan`, `flush`, `recovery`)
- [x] Single-writer `WriteProcessor` queue & CAS-based memtable rotation
- [x] Async Size-Tiered Compaction (STCS) with K-way merge
- [x] Non-blocking NIO TCP ingestion server (`ServerSocketChannel` + `Selector`)
- [x] Lock-free `LongAdder` runtime metrics
- [x] JMH benchmark suite & comprehensive unit/integration/crash-recovery tests

---

### Principal Hardening Roadmap (`v2.0`)

#### M1: Crash-Safe Durability & Zero-SIGSEGV `mmap`
- [ ] Implement 1:1 segmented WAL rotation (`wal-{genId}.log`) tied to memtable generations
- [ ] Pre-allocate WAL segments (`walSegmentSize`) and add group-commit batching for `FSYNC_EVERY_WRITE`
- [ ] Implement append-only `MANIFEST` log (`VersionEdit` with CRC32C) and atomic `CURRENT` rename + `dir.fsync()`
- [ ] Write SSTables atomically via `.sst.tmp` -> `fsync(file)` -> `ATOMIC_MOVE` -> `MANIFEST` commit; clean orphans on boot
- [ ] Enforce monotonic `seqNo` tie-breaking across memtables, `SCAN` merge iterators, and compaction
- [ ] Build `VersionSet` + `RefCountedSSTable` pinning so `mmap` unmap and file deletion occur strictly at `refCount == 0`
- [ ] **Exit Gate:** Pass automated `kill -9` crash-monkey suite (50+ randomized kills under concurrent `WRITE`/`SCAN`/compaction) with 0 lost ACKed writes and 0 `SIGSEGV` crashes

#### M2: SSTable v2 Format & Time-Series Pruning
- [ ] Refactor SSTable into 4–16 KB compressed data blocks (Delta-of-Delta timestamps + Gorilla XOR float64 values)
- [ ] Add per-block CRC32C verification on read (fail fast with `CorruptSSTableException` on bit-rot)
- [ ] Store `[minTs, maxTs]` bounds and `seriesId`-keyed Bloom filters in SSTable metadata for range `SCAN` pruning
- [ ] Implement lazy K-way merging `SCAN` iterator with `seqNo` deduplication (avoid full-result heap materialization)
- [ ] **Exit Gate:** Ingest 10M samples across 1,000 series; verify > 4x compression ratio, > 90% SSTable skip rate on narrow-window scans, and bit-rot detection test pass

#### M3: True Zero-GC Off-Heap MemTable & Backpressure
- [ ] Build pooled off-heap `SlabAllocator` (4 MB `MemorySegment` / `DirectByteBuffer` slabs)
- [ ] Implement `ArenaOffHeapMemTable` storing SkipList pointers (32-bit offsets) and key/value bytes entirely off-heap
- [ ] Replace unbounded ingress queue with a pre-allocated bounded ring buffer (zero per-write command allocation)
- [ ] Enforce `maxImmutableMemtables` cap and explicit backpressure (`BLOCK_PRODUCER` vs. `FAIL_FAST` with `ERR_BACKPRESSURE`)
- [ ] **Exit Gate:** Profile 50k writes/sec with `async-profiler` (`-e alloc`) verifying near-zero engine heap allocation; prove flat memory under artificially throttled disk flush

#### M4: TWCS, Compaction I/O Pacing & Hardened NIO Server
- [ ] Implement `TimeWindowCompactionStrategy` (`TWCS`) with configurable `windowDuration` and `outOfOrderGraceWindow`
- [ ] Add `O(1)` TTL retention drops via metadata-only `VersionEdit` file deletion
- [ ] Add token-bucket `IoRateLimiter` + chunked flush pacing on compaction writes to protect WAL `fsync` latency
- [ ] Decouple NIO `Selector` thread from read/scan worker pool and add `FLUSH`, `STATS`, `HEALTH` admin commands
- [ ] **Exit Gate:** Sustain 40k writes/sec during active 5 GB compaction with P99.9 write latency within 2x of no-compaction baseline; drop expired windows in < 10 ms

#### M5: Open-Loop Latency Harness & Systems Report
- [ ] Build open-loop fixed-rate load generator with `HdrHistogram` (eliminating coordinated omission)
- [ ] Run A/B matrices: G1GC vs. Generational ZGC, On-Heap vs. `ArenaOffHeapMemTable`, `mmap` vs. `pread`, STCS vs. TWCS
- [ ] Publish reproducible P50/P99/P99.9/P99.99 latency CDFs, allocation flamegraphs, and write-amplification report

---

## Benchmarking Philosophy

Microbenchmarks (JMH) measure isolated data-structure costs, but closed-loop tests hide **Coordinated Omission** when GC or compaction stalls slow the client down. NanoTSDB evaluates latency using both:

- **JMH:** Micro-level comparisons (Bloom filter lookup, Gorilla codec throughput, SkipList put/get, `mmap` vs. `pread`).
- **Open-Loop HdrHistogram Suite (`v2.0`):** Fixed arrival-rate ingestion measuring true end-to-end P50–P99.99 write and read latency across sustained flush and compaction windows.

---

## License

MIT
