# KVStore — LSM-Tree Storage Engine

A crash-safe, persistent key-value storage engine built from scratch in Go, implementing the Log-Structured Merge-Tree design used by LevelDB, RocksDB, and Cassandra.

## Architecture

```
   PUT/DELETE                         GET                         SCAN
      │                                │                            │
      ▼                                ▼                            ▼
 ┌─────────┐  append   ┌────────────────────────────────────────────────┐
 │   WAL   │◀──────────│  ENGINE                                        │
 │ (fsync) │           │   active memtable (skiplist, sorted)           │
 └─────────┘           │   frozen memtables (being flushed)             │
                       │                                                │
                       │   GET: memtable → frozen → SSTables new→old   │
                       │        (bloom filter skip + sparse index seek) │
                       └───────────────────────┬────────────────────────┘
                                               │ flush when full
                                               ▼
                       ┌────────────────────────────────────────────────┐
                       │  Level 0:  SSTable  SSTable  (may overlap)     │
                       │  Level 1:  SSTable  SSTable  (non-overlapping) │
                       │  Level 2:  ...                                 │
                       │     ▲ background compaction merges down levels │
                       └────────────────────────────────────────────────┘
```

## Features

- **Write-Ahead Log (WAL)** — every acknowledged write is fsynced before returning. Configurable fsync modes: per-write, group commit, periodic.
- **Skiplist Memtable** — probabilistic O(log n) sorted structure (p=0.25, 16 levels). Single writer, many concurrent readers.
- **SSTables** — immutable sorted files with CRC32 per block, sparse index, bloom filter, and binary footer.
- **Bloom Filters** — per-SSTable FNV-1a double-hashing (Kirsch-Mitzenmacher). ~1% false-positive rate at 10 bits/key.
- **Background Compaction** — both size-tiered and leveled strategies. Bounds SSTable count and space amplification.
- **Crash Recovery** — WAL replay on startup. Verified across kill-9 cycles with 0 acknowledged writes lost.
- **Web Dashboard** — live metrics at `localhost:8080`: write/read throughput, SSTable level pyramid, bloom filter hit rate, compaction status.

## Quick Start

```bash
# Build everything
make build

# Start interactive REPL
./bin/kvstore --db=/tmp/mydb

# Run benchmarks
make bench

# Verify crash recovery (write N keys, kill -9, verify all recovered)
make crashtest

# Launch with web dashboard
./bin/kvstore --db=/tmp/mydb --dashboard
```

## REPL Commands

```
> put user:001 "Alice"      # store a key
> get user:001              # retrieve
> delete user:001           # tombstone
> scan user: user:z         # range query
> stats                     # engine metrics
> compact                   # trigger manual compaction
```

## The Three Amplifications

| | Size-Tiered | Leveled |
|---|---|---|
| Write amp | ~10x (T) | ~50x (T × log_T DB) |
| Read amp | O(log N) + L0 checks | O(log N), 1 file/level |
| Space amp | ~1.1x | ~1.1x |

Leveled compaction is the RocksDB/LevelDB default: lower space and read amplification at the cost of higher write amplification.

## Benchmark Results

*Fill in after Phase 7 benchmarks complete.*

| Workload | Ops/sec | p50 (ms) | p99 (ms) |
|----------|---------|----------|----------|
| Sequential write (group commit) | TBD | TBD | TBD |
| Random read (bloom ON) | TBD | TBD | TBD |
| Random read (bloom OFF) | TBD | TBD | TBD |
| Crash recovery (10k keys) | TBD | TBD | TBD |

## Crash Recovery Proof

```bash
make crashtest
# === Crash Recovery Test ===
# Writing 10000 keys to /tmp/crash-..., then kill -9...
# ✓ PASS: 10000 acknowledged writes recovered. 0 phantom writes.
```

## Build Status

- [x] Phase 0: Binary record format with CRC32
- [x] Phase 1: WAL + skiplist memtable + crash recovery
- [ ] Phase 2: SSTable flush
- [ ] Phase 3: Bloom filters + sparse index
- [ ] Phase 4: Background compaction + MANIFEST
- [ ] Phase 5: SCAN / range queries
- [ ] Phase 6: Leveled compaction
- [ ] Phase 7: CLI + benchmarks + web dashboard
