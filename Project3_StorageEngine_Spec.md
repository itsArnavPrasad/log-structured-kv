# Project 3 — KVStore: A Persistent Key-Value Storage Engine (LSM-Tree)

> **One-line pitch:** A durable, crash-safe key-value storage engine built from scratch — write-ahead log, in-memory memtable, on-disk sorted tables, bloom filters, and background compaction — the engine that sits underneath LevelDB, RocksDB, Cassandra, and most modern databases.

This document is your complete reference. Build straight from it. A **mini-Redis alternative** is in §12 if you'd rather emphasize networking/concurrency over storage.

---

## 1. TL;DR

You are building the layer a database uses to actually put bytes on disk and get them back fast — correctly, even if the process is killed mid-write. The toy version is a hashmap with `save()`. The version that **screams "hire him"** understands the LSM-tree write path, can explain read/write/space **amplification** tradeoffs, survives a crash without losing acknowledged writes, and has **benchmarks** to back it up.

**Targets:** Databricks (data systems), Palantir, Cloudflare, Google, and general backend everywhere. It complements the ledger (which leans *on* a database) by showing you can build the thing a database is *made of*.

---

## 2. Why we're building it

**The signal it sends:** "I understand systems below the application layer — durability, on-disk data structures, concurrency, and the performance tradeoffs that define real databases." This is the densest "fundamentals" signal you can manufacture without a CS-branch transcript, which matters because you're a Civil-branch candidate who needs to *prove* systems competence rather than have it assumed.

**The gap it fills:** low-level systems, durability/crash-recovery, data structures with real reasoning, and a genuine performance story (profiled, benchmarked). Nothing in your current portfolio touches this.

**Why an LSM-tree specifically:** it's the structure behind the databases these companies run (RocksDB at Meta, Cassandra/ScyllaDB, CockroachDB, TiKV). Implementing one means you can hold a real conversation about how those systems work — far more interview-rich than a plain B-tree or hashmap.

---

## 3. What it should achieve (definition of done)

**Functional goals**
- `PUT(key, value)`, `GET(key)`, `DELETE(key)`, and `SCAN(start, end)` (range query).
- **Durability:** an acknowledged `PUT` survives a process crash (WAL + fsync).
- **Crash recovery:** on restart, the engine reconstructs correct state by replaying the WAL.
- **Persistence to sorted on-disk tables (SSTables)** with an index and a bloom filter.
- **Background compaction** that merges SSTables, drops overwritten/deleted keys, and bounds space.

**Correctness invariants**
1. A `GET` returns the value of the most recent `PUT`/`DELETE` for that key.
2. After a crash + recovery, no acknowledged write is lost and no phantom write appears.
3. A deleted key never resurfaces (tombstones survive compaction until safe to drop).

**Target metrics (fill in your real numbers)**
- Write throughput: `[X]` ops/sec (sequential WAL append + memtable insert).
- Read throughput / latency: `[X]` ops/sec, p99 `[Y]` ms (with vs. without bloom filters — the contrast is the story).
- **Bloom-filter impact:** "reduced unnecessary SSTable reads by `[X]%`."
- **Recovery:** restart after kill -9 with `[N]` acknowledged writes → 0 lost.
- Optional: compare against LevelDB/RocksDB on the same workload, or report your own write/space amplification.

---

## 4. Core concepts primer (understand before you code)

**Why LSM and not just a B-tree?** A B-tree does in-place updates → **random** disk writes. An LSM-tree turns all writes into **sequential** appends (fast on every storage medium) by buffering in memory and flushing sorted batches, then cleaning up later via compaction. The cost: reads may have to check several places, and compaction rewrites data. This **write-optimized** tradeoff is the entire conceptual core — own it.

**The three amplifications (memorize these — they are the interview):**
- **Write amplification:** bytes written to disk ÷ bytes of user data. Compaction rewrites data multiple times → WA > 1.
- **Read amplification:** disk reads per logical read. A key might be in the memtable or any SSTable → you may check many.
- **Space amplification:** disk used ÷ live data size. Obsolete/overwritten versions linger until compaction reclaims them.
- The punchline: **you cannot minimize all three at once.** Leveled compaction lowers space/read amp at the cost of write amp; size-tiered does the opposite. Saying this sentence well is worth an interview.

**Write path:** `PUT` → append to WAL (durability) → insert into in-memory **memtable** (sorted). When the memtable is full → freeze it, flush to an immutable **SSTable** on disk, start a fresh memtable + WAL.

**Read path:** check the active memtable → frozen memtables → SSTables newest-to-oldest. Use a **bloom filter** per SSTable to skip ones that definitely don't contain the key, and a **sparse index** to jump near the right block.

**Tombstones:** a delete writes a special "tombstone" marker, not an actual removal (the old value may live in an older SSTable). The tombstone shadows the value on reads and is physically dropped only during compaction once no older SSTable could contain the key.

---

## 5. Architecture & data model

```
   PUT/DELETE                         GET                         SCAN
      │                                │                            │
      ▼                                ▼                            ▼
 ┌─────────┐  append   ┌────────────────────────────────────────────────┐
 │   WAL   │◀──────────│  ENGINE                                          │
 │ (fsync) │           │   active memtable (skiplist, sorted)             │
 └─────────┘           │   frozen memtables (being flushed)               │
                       │                                                  │
                       │   GET: memtable → frozen → SSTables newest→old   │
                       │        (bloom filter skip + sparse index seek)   │
                       └───────────────────────┬──────────────────────────┘
                                                │ flush when full
                                                ▼
                       ┌──────────────────────────────────────────────────┐
                       │  Level 0:  SSTable  SSTable  SSTable  (may overlap)│
                       │  Level 1:  SSTable  SSTable  ...   (non-overlapping)│
                       │  Level 2:  ...                                     │
                       │     ▲ background compaction merges down levels     │
                       └──────────────────────────────────────────────────┘
                       MANIFEST = which SSTables exist at which level
```

**SSTable on-disk layout (design it explicitly — interviewers love this):**
```
┌─────────────────────────────────────────────────────────┐
│ Data blocks:  [k,v][k,v][k,v] ... (sorted by key)         │
│ Index block:  sparse {first_key_of_block → block_offset}  │
│ Bloom filter: serialized bitset + hash count              │
│ Footer:       offsets of index & bloom + magic + CRC      │
└─────────────────────────────────────────────────────────┘
```
Each record: `crc | seq_no | key_len | val_len | key | value | type(put/tombstone)`. The CRC catches on-disk corruption (good talking point).

**WAL record:** same shape, appended sequentially; fsync'd (or group-committed) before the `PUT` is acknowledged.

**MANIFEST:** a small append-only log of "SSTable X added to level L / removed" so that after a crash the engine knows the exact on-disk set. (LevelDB does exactly this.)

---

## 6. Key design decisions & tradeoffs (the depth)

### 6.1 Memtable structure: skiplist vs balanced tree
Use a **skiplist** (what LevelDB uses). It keeps keys sorted (needed for ordered flush + range scans), supports O(log n) insert/lookup, and — crucially — allows **concurrent reads during writes** more easily than a red-black tree. Be ready to explain why sorted order matters (so flush produces a sorted SSTable for free, and SCAN works).

### 6.2 Durability: when do you fsync?
- fsync the WAL **before acknowledging** each `PUT` → strongest durability, slowest.
- **Group commit:** batch many writes, one fsync → big throughput win, tiny latency cost. Industrial default.
- fsync periodically → fastest, can lose the last few ms on crash (acceptable for some workloads).
- Make it configurable and **benchmark the difference.** "Group commit raised write throughput from [X] to [Y] ops/sec" is a great line.

### 6.3 Compaction strategy: size-tiered vs leveled
- **Size-tiered** (simpler — start here): when you have N SSTables of similar size, merge them into one bigger one. Low write amp, **high** space amp (duplicate keys across tiers).
- **Leveled** (more impressive — stretch): levels grow ~10× each; within L1+ SSTables are **non-overlapping** (binary-searchable). Low space/read amp, **higher** write amp. This is the RocksDB/LevelDB default.
- L0 is special: SSTables there can overlap (they're fresh memtable flushes), so reads check all L0 tables.
- Your story: "I implemented size-tiered first for simplicity, then [optionally] leveled to bound space amplification, and I can explain why each makes the opposite amplification tradeoff."

### 6.4 Bloom filters: making reads cheap
A bloom filter per SSTable answers "is this key *maybe* here?" with no disk read. If "no," skip the table entirely. This collapses read amplification for the common "key not present in old tables" case. Tune bits-per-key (e.g., ~10 bits → ~1% false-positive). **Benchmark GET throughput with filters on vs off** — the gap is one of your headline numbers.

### 6.5 Crash recovery
On startup: read the MANIFEST to learn the SSTable set, then **replay the WAL** into a fresh memtable. Acknowledged writes were in the WAL → recovered. Writes never WAL'd → never acknowledged → correctly absent. Test this for real with `kill -9` mid-load (see §8). A working recovery demo is disproportionately convincing.

### 6.6 Concurrency model
A single writer (serializes WAL appends + memtable inserts) with **many concurrent readers** is the simplest correct design and is what you should ship. Memtable flush happens on a background thread; the in-flush memtable becomes read-only ("frozen") so reads still see it. Discuss why a single writer avoids a class of races, and how you'd shard for multi-writer scaling.

---

## 7. Build plan (phased)

Two scope tiers — pick based on time. **Phase 1–3 = a complete, durable, recoverable store (Bitcask-equivalent quality).** Phase 4–6 = the full LSM that maximizes the signal.

**Phase 0 — Foundations (½ day).** Repo, language choice (§9), record encoding (CRC framing), file helpers.

**Phase 1 — WAL + memtable + recovery (3–4 days).** `PUT/GET/DELETE` into a skiplist memtable, every write appended to a fsync'd WAL. On startup, replay WAL. **Milestone: a durable in-memory store that survives a crash.** This alone is already a real project.

**Phase 2 — SSTable flush (2–3 days).** When the memtable exceeds a threshold, freeze it and write a sorted SSTable (data blocks + sparse index + footer + CRC). Reads now check memtable → SSTables newest→oldest. Truncate the WAL after a successful flush.

**Phase 3 — Bloom filters + sparse-index seeks (2 days).** Add a per-SSTable bloom filter and block-level index so GET doesn't scan whole tables. Benchmark on/off.

**Phase 4 — Compaction (3–5 days).** Background size-tiered compaction: merge-sort SSTables, keep newest version per key, drop tombstones when safe. Track everything in the MANIFEST.

**Phase 5 — SCAN / range queries (2 days).** A merging iterator across memtable + all SSTables (heap-merge by key, newest wins). Showcases the "sorted" payoff.

**Phase 6 — Leveled compaction (stretch, 3–4 days).** Convert L1+ to non-overlapping SSTables with the ~10× level sizing. Re-benchmark amplification vs size-tiered.

---

## 8. Benchmarking & correctness proof

- **Throughput:** a load tool issuing PUT/GET mixes (e.g., 80/20). Report ops/sec and p99 (use a histogram). Vary value sizes.
- **Bloom-filter contrast:** same read workload with filters enabled vs disabled → report the reduction in SSTable reads / latency. Headline number.
- **fsync mode contrast:** per-write fsync vs group commit vs periodic → throughput table.
- **Recovery proof:** script that PUTs N keys (capturing acks), `kill -9`s the process, restarts, and verifies every acked key reads back correctly and no un-acked key appears. **"0 acknowledged writes lost across [N] crash-recovery cycles."**
- **(Stretch) vs RocksDB/LevelDB:** run the same workload through their CLI/bindings for an honest comparison; expect to be slower and *say so* — the point is you understand the gap.

Put a benchmark table + an architecture diagram in the README.

---

## 9. Tech stack & repo structure

- **Language:** **Go** (great for the concurrent reader / background-compaction model, fast to build, readable) — recommended. **C++ or Rust** if you specifically want to flex manual memory management and low-level performance (more impressive, slower to build; Rust's ownership model is a nice fit for buffer lifetimes). Pick based on whether you want to also reuse this as C++ practice for CP/interviews.
- **No storage libraries** — that's the point. Std lib only for file I/O, hashing (for bloom), and CRC.
- **Infra:** `Makefile`, GitHub Actions running tests + the crash-recovery script on every push.

```
kvstore/
  cmd/bench/          # load + benchmark harness
  cmd/crashtest/      # kill -9 recovery proof  <-- disproportionately convincing
  internal/wal/
  internal/memtable/  # skiplist
  internal/sstable/   # writer, reader, sparse index
  internal/bloom/
  internal/compaction/
  internal/manifest/
  internal/engine/    # ties it together; read/write paths
  README.md           # arch diagram, amplification explainer, benchmarks
```

---

## 10. Resume phrasing

Use 2–3 bullets. Fill brackets with measured numbers.

**Title line:** `KVStore: LSM-Tree Storage Engine | Self Project | Go (or C++/Rust)`

- Built a persistent key-value storage engine from scratch with a write-ahead log, skiplist memtable, on-disk sorted SSTables, and background compaction; sustained **[X]** writes/sec via sequential WAL appends.
- Added per-SSTable bloom filters and a sparse block index, cutting unnecessary SSTable reads by **[X]%** and lowering p99 GET latency from **[A]** to **[B]** ms.
- Implemented crash recovery via WAL replay (verified across **[N]** kill-9 cycles with 0 acknowledged writes lost) and **[size-tiered/leveled]** compaction, with a benchmark study of the write/read/space amplification tradeoffs.

**Compressed one-liner:**
- Built an LSM-tree storage engine (WAL, memtable, SSTables, bloom filters, compaction) in Go; crash-safe recovery and a bloom-filter read-path optimization cutting SSTable reads **[X]%**.

---

## 11. How to present it in interviews

**The 60-second walkthrough:** "It's a from-scratch LSM storage engine, like a mini LevelDB. Writes go to a write-ahead log for durability and into a sorted in-memory memtable; when that fills, it flushes to an immutable sorted file on disk. Reads check memory then disk files newest-to-oldest, using a bloom filter per file to skip ones that can't contain the key. A background compaction merges files and reclaims space. The hard parts were crash recovery and the amplification tradeoffs in compaction."

**Draw this:** the write path (WAL + memtable → SSTable flush) and the leveled SSTables with compaction arrows. Label the bloom filter on the read path.

**Bait questions you're ready to crush:**
- *"Why an LSM-tree over a B-tree?"* → sequential vs random writes; write-optimized; the amplification tradeoff.
- *"What are read/write/space amplification and how do you trade them?"* → §4 + §6.3; the "can't minimize all three" line.
- *"How do reads stay fast with many SSTables?"* → bloom filters + sparse index + level ordering.
- *"Process is killed mid-write — what happens?"* → WAL replay; acked writes recovered, un-acked correctly absent; demo it.
- *"How does a delete work if the value is in an old file?"* → tombstones, shadowing, dropped during compaction.
- *"Size-tiered vs leveled compaction?"* → §6.3; opposite amplification tradeoffs.
- *"When do you fsync?"* → durability vs throughput; group commit.

**Scaling / extension follow-ups:**
- *"How would you make it concurrent for writes?"* → shard the keyspace; per-shard single writer; or a lock-free memtable. Be honest you built single-writer.
- *"How would you add transactions / snapshots?"* → sequence numbers per write + MVCC reads at a snapshot seq.
- *"Distributed?"* → out of scope, but mention range-sharding + replication (Raft) as the path — ties to systems knowledge.

**Things to admit proactively:** single-node, single-writer, not as optimized as RocksDB. Naming the gap to production engines shows you know what production engines do.

---

## 12. Alternative: mini-Redis (if you prefer networking + concurrency over storage)

Same slot, different emphasis. Build an in-memory KV server speaking the **RESP** protocol over TCP.

- **Core:** TCP server, RESP parser, `GET/SET/DEL/EXPIRE/INCR`, a concurrent hashmap, **TTL** (lazy + active expiry), **LRU/LFU eviction** at a memory cap, optional pipelining and pub/sub.
- **Depth/bait:** event loop (epoll) vs thread-per-connection vs goroutine-per-connection; lock granularity (single mutex vs sharded locks vs lock-free); eviction-policy comparison; memory accounting.
- **Benchmark:** drive it with the real `redis-benchmark` tool; report ops/sec and p99 **vs actual Redis** on the same commands.
- **Resume line:** "Built a concurrent in-memory key-value server speaking the RESP protocol with TTL expiry and LRU eviction; benchmarked at **[X]%** of Redis throughput on `redis-benchmark` with p99 **[Y]** ms."
- **Cares most:** Cloudflare (networking), Google, general backend.

**Pick storage engine if** you want the databases/Databricks angle and richer "amplification" depth. **Pick mini-Redis if** you want networking + concurrency and a faster, cleaner build with an easy apples-to-apples benchmark against real Redis. **Do one, not both** — they send overlapping signals.

---

## 13. Resources to read
- LevelDB source + "LevelDB implementation notes" (the canonical small LSM to model after).
- RocksDB wiki: compaction styles, bloom filters, amplification.
- "Log-Structured Merge-Tree" (O'Neil et al., 1996) — skim the original.
- Martin Kleppmann, *Designing Data-Intensive Applications*, Ch. 3 (Storage and Retrieval) — read before interviewing; covers LSM vs B-tree, SSTables, bloom filters directly.
- For mini-Redis: the RESP protocol spec (redis.io/docs/reference/protocol-spec) and Redis "expiry" + "eviction policies" docs.
