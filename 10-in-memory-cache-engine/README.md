# 🏗️ Dự Án 10: In-Memory Cache Engine — "GoCache" (Build Your Own Redis)

## Domain: Storage Engine / Database Internals

---

## 1. Bối Cảnh & Mô Tả

Xây dựng một **In-Memory Cache Engine từ scratch** — tự implement một hệ thống tương tự Redis với các tính năng core:

- **RESP Protocol** parser (Redis Serialization Protocol) — compatible với `redis-cli`
- **Data Structures**: String, List, Hash, Set, Sorted Set
- **Eviction Policies**: LRU, LFU, Random, TTL-based
- **Persistence**: AOF (Append-Only File) + RDB (Snapshot)
- **Master-Replica Replication**: async replication protocol
- **Pub/Sub**: publish/subscribe messaging
- **Lua Scripting**: embedded Lua interpreter cho atomic operations

Đây là dự án **"deep understanding"** — không chỉ dùng Redis mà **hiểu Redis hoạt động thế nào từ bên trong**. Kiến thức này giúp bạn debug production Redis issues, tune performance, và thiết kế cache strategies tốt hơn.

---

## 2. Chỉ Số Chịu Tải (SLAs)

| Metric | Target |
|---|---|
| **Operations/second** | 200,000 ops/s (single-threaded event loop) |
| **p99 Latency** | ≤ 1ms (GET/SET simple key) |
| **Max Memory** | Configurable (default 1GB) |
| **Max Keys** | 10,000,000 keys |
| **Max Connections** | 10,000 concurrent clients |
| **Persistence (AOF fsync)** | Configurable: always / everysec / no |
| **Replication Lag** | ≤ 100ms (master → replica) |
| **RDB Snapshot Time** | ≤ 5s cho 1M keys |
| **Key Expiry Accuracy** | ≤ 1 giây deviation |
| **RESP Compatibility** | Compatible với `redis-cli`, `go-redis` client |

---

## 3. Tech Stack

| Layer | Technology | Lý Do |
|---|---|---|
| **Language** | Go 1.23+ | Manual memory management awareness, goroutine cho I/O |
| **Network** | `net.Listener` + custom event loop | Single-threaded command processing (like Redis) |
| **Protocol** | RESP2/RESP3 (Redis Serialization Protocol) | Wire-compatible với Redis clients |
| **Persistence** | Custom AOF + RDB implementation | File I/O, serialization, crash recovery |
| **Lua Engine** | `yuin/gopher-lua` | Embedded Lua cho scripting support |
| **Testing** | Go testing + `redis-benchmark` + `redis-cli` | Compatibility testing với real Redis tools |
| **Benchmarking** | `redis-benchmark` (official Redis tool) | Apples-to-apples comparison vs real Redis |

---

## 4. Kiến Trúc Hệ Thống

### 4.1 Architecture Overview

```
┌─────────────────────────────────────────────────────────┐
│                    GoCache Server                        │
│                                                          │
│  ┌────────────────────────────────────────────────────┐  │
│  │                  Network Layer                      │  │
│  │  ┌──────────┐  ┌──────────┐  ┌──────────┐         │  │
│  │  │ Client 1 │  │ Client 2 │  │ Client N │  (10K)  │  │
│  │  │ Conn     │  │ Conn     │  │ Conn     │         │  │
│  │  └────┬─────┘  └────┬─────┘  └────┬─────┘         │  │
│  │       │              │              │               │  │
│  │  ┌────▼──────────────▼──────────────▼─────┐        │  │
│  │  │         RESP Protocol Parser            │        │  │
│  │  │    (Decode commands, Encode responses)   │        │  │
│  │  └────────────────┬───────────────────────┘        │  │
│  └───────────────────┼────────────────────────────────┘  │
│                      │                                    │
│  ┌───────────────────▼────────────────────────────────┐  │
│  │              Command Processor                      │  │
│  │         (Single-threaded event loop)                │  │
│  │                                                     │  │
│  │  ┌───────────┐  ┌──────────┐  ┌──────────────┐    │  │
│  │  │ Command   │  │   Lua    │  │  Pub/Sub     │    │  │
│  │  │ Router    │  │  Engine  │  │  Manager     │    │  │
│  │  └─────┬─────┘  └──────────┘  └──────────────┘    │  │
│  └────────┼───────────────────────────────────────────┘  │
│           │                                               │
│  ┌────────▼───────────────────────────────────────────┐  │
│  │              Data Structure Layer                   │  │
│  │                                                     │  │
│  │  ┌────────┐ ┌──────┐ ┌──────┐ ┌─────┐ ┌────────┐ │  │
│  │  │ String │ │ List │ │ Hash │ │ Set │ │SortedSet│ │  │
│  │  │([]byte)│ │(DLL) │ │(Map) │ │(Map)│ │(SkipLst)│ │  │
│  │  └────────┘ └──────┘ └──────┘ └─────┘ └────────┘ │  │
│  │                                                     │  │
│  │  ┌──────────────────────────────────────────────┐  │  │
│  │  │          Key-Value Store (HashMap)            │  │  │
│  │  │    key → {type, value_ptr, expiry, lru_node} │  │  │
│  │  └──────────────────────────────────────────────┘  │  │
│  └─────────────────────────────────────────────────────┘  │
│                                                           │
│  ┌─────────────────────────────────────────────────────┐  │
│  │              Persistence Layer                       │  │
│  │  ┌──────────────┐  ┌──────────────────┐             │  │
│  │  │ AOF Writer   │  │ RDB Snapshotter  │             │  │
│  │  │ (Append-only)│  │ (Fork + Serialize)│             │  │
│  │  └──────────────┘  └──────────────────┘             │  │
│  └─────────────────────────────────────────────────────┘  │
│                                                           │
│  ┌─────────────────────────────────────────────────────┐  │
│  │              Replication Layer                       │  │
│  │  ┌──────────────┐  ┌──────────────────┐             │  │
│  │  │ Master Mode  │  │  Replica Mode    │             │  │
│  │  │ (Send cmds)  │  │ (Receive + apply)│             │  │
│  │  └──────────────┘  └──────────────────┘             │  │
│  └─────────────────────────────────────────────────────┘  │
└───────────────────────────────────────────────────────────┘
```

### 4.2 Data Flow — Command Processing

```
=== Simple SET/GET Flow ===

1. [Client] ──TCP──▶ [GoCache Server]
   RESP: *3\r\n$3\r\nSET\r\n$5\r\nmykey\r\n$7\r\nmyvalue\r\n

2. [Network Layer]:
   a. Read from TCP socket (bufio.Reader)
   b. RESP Parser: decode → Command{Name: "SET", Args: ["mykey", "myvalue"]}

3. [Command Processor] (single-threaded):
   a. Route: "SET" → SetCommand handler
   b. Execute:
      - Check memory limit (evict if needed)
      - HashMap: store key="mykey" → Entry{type: STRING, value: []byte("myvalue")}
      - If TTL specified: set expiry timestamp
      - Update LRU access order
   c. Build response: "+OK\r\n"

4. [AOF Writer] (background):
   a. Append command to AOF buffer: "*3\r\n$3\r\nSET\r\n..."
   b. Based on fsync policy:
      - "always": fsync immediately
      - "everysec": fsync mỗi giây (background goroutine)
      - "no": let OS decide

5. [Replication] (if master):
   a. Propagate command to all connected replicas
   b. Replica receive → execute same command → stay in sync

6. [Network Layer]:
   a. Write "+OK\r\n" to client's write buffer
   b. Flush to TCP socket

=== Sorted Set Flow (ZADD + ZRANGEBYSCORE) ===

1. ZADD leaderboard 100 "player-1" 200 "player-2" 150 "player-3"
   → SkipList insert: {score: 100, member: "player-1"}, ...
   → HashMap for O(1) member lookup: "player-1" → score

2. ZRANGEBYSCORE leaderboard 100 200
   → SkipList range scan: find node with score ≥ 100, iterate until score > 200
   → Return: ["player-1", "100", "player-3", "150", "player-2", "200"]

=== Key Expiry Flow ===

Strategy 1: Lazy expiry
- On GET: check if key expired → if yes: delete, return nil
- Pro: no CPU overhead for unused keys. Con: memory not freed until accessed

Strategy 2: Active expiry (background, every 100ms)
- Random sample 20 keys with TTL
- Delete expired ones
- If > 25% were expired → repeat immediately (aggressive cleanup)
- Pro: proactive memory cleanup. Con: CPU cost

GoCache: Use BOTH strategies (like Redis)

=== Eviction Flow (khi memory > maxmemory) ===

LRU Eviction:
1. Maintain doubly-linked list: head = most recent, tail = least recent
2. On every key access: move node to head
3. When evict needed: remove from tail

LFU Eviction:
1. Each key has access counter (logarithmic, decays over time)
2. Evict key with lowest counter
3. Counter formula: counter = log(counter) + 1 (probabilistic increment)

Approximate LRU (like Redis):
1. Don't maintain full linked list (expensive per access)
2. Instead: each key has last_access_time
3. Evict: random sample 5 keys → evict the one with oldest last_access_time
4. Pro: O(1) per access (no list manipulation). Con: approximate, not exact
```

### 4.3 Components

| Component | Responsibility |
|---|---|
| **RESP Parser** | Decode RESP protocol → Command struct, Encode responses |
| **Command Router** | Map command name → handler function |
| **Key-Value Store** | Core HashMap, key metadata, memory tracking |
| **String Type** | Simple key-value, INCR/DECR, APPEND, bit operations |
| **List Type** | Doubly-linked list, LPUSH/RPUSH/LPOP/RPOP, blocking pop |
| **Hash Type** | Nested hashmap, HSET/HGET/HGETALL |
| **Set Type** | Unordered unique collection, SADD/SMEMBERS/SINTER |
| **Sorted Set Type** | Skip List + HashMap, ZADD/ZRANGE/ZRANGEBYSCORE |
| **Expiry Manager** | Lazy + Active expiry, TTL management |
| **Eviction Engine** | LRU/LFU/Random eviction khi memory limit reached |
| **AOF Persistence** | Append-only file write, rewrite (compaction), recovery |
| **RDB Persistence** | Point-in-time snapshot, background save |
| **Replication Engine** | Master: command propagation. Replica: sync + apply |
| **Pub/Sub Manager** | Channel subscriptions, message fanout |
| **Lua Engine** | Script execution, EVAL/EVALSHA commands |

---

## 5. Core Golang Challenges

### Challenge 1: Single-Threaded Event Loop + Concurrent Network I/O

**Vấn đề:** Redis là single-threaded cho command processing (đảm bảo atomicity mà không cần locks). Nhưng Go là concurrent by nature (goroutines everywhere). Phải design sao cho network I/O concurrent (many clients) nhưng command execution serial (one at a time).

**Yêu cầu kỹ thuật:**
- **Architecture:**
  ```
  N goroutines: read from client TCP → parse RESP → send Command to central channel
  1 goroutine: event loop — read from command channel → execute → send response
  N goroutines: write responses back to clients
  ```
- **Command channel design:**
  - `chan Command` — bounded buffer (backpressure khi full)
  - Mỗi Command chứa `responseChan chan Response` — event loop gửi result back
  - Or: mỗi client connection struct có embedded response channel
- **Pipeline support:**
  - Client gửi multiple commands without waiting for response
  - Parser: batch-parse all commands → send all to event loop → batch-write responses
  - Critical cho throughput: 200K ops/s requires pipelining
- **Blocking commands (BLPOP, BRPOP):**
  - Cannot block event loop!
  - Solution: register callback, event loop notifies when data available
  - `select` statement cho timeout handling
- **Goroutine lifecycle:**
  - Client disconnect → cleanup goroutines, unsubscribe pub/sub, remove blocking waits
  - Graceful shutdown: drain command channel, flush AOF, close connections

**Kỹ năng Go cần dùng:** Channel patterns (request-response via channels), `select` statement, goroutine-per-connection, `bufio.Reader`/`bufio.Writer`, `net.Conn` lifecycle, `sync.WaitGroup` cho shutdown

---

### Challenge 2: Skip List Implementation — Sorted Set Data Structure

**Vấn đề:** Sorted Set là data structure phức tạp nhất trong Redis. Cần support: insert O(log N), delete O(log N), range query O(log N + M), rank query O(log N). Phải tự implement Skip List từ scratch — Go standard library không có.

**Yêu cầu kỹ thuật:**
- **Skip List design:**
  ```
  Level 3: HEAD ──────────────────────────────────── NIL
  Level 2: HEAD ──────────── 30 ──────────── 70 ── NIL
  Level 1: HEAD ──── 10 ──── 30 ──── 50 ──── 70 ── NIL
  Level 0: HEAD ── 10 ── 20 ── 30 ── 40 ── 50 ── 60 ── 70 ── NIL
  ```
  - Max level: 32 (like Redis)
  - Level probability: p = 0.25 (each node has 25% chance of being promoted)
  - Forward pointers + span (for rank calculation)
- **Operations to implement:**
  - `Insert(score float64, member string)` → O(log N)
  - `Delete(score float64, member string)` → O(log N)
  - `GetByRank(rank int)` → O(log N) — using span counters
  - `RangeByScore(min, max float64)` → O(log N + M)
  - `RangeByRank(start, stop int)` → O(log N + M)
  - `Rank(member string)` → O(log N)
- **Dual indexing** (like Redis):
  - Skip List: sorted by score → efficient range queries
  - HashMap: member → score → efficient O(1) lookup/update
  - Both must be kept in sync on every mutation
- **Memory optimization:**
  - Node pool: `sync.Pool` cho skip list nodes (reduce allocations)
  - Compact node layout: avoid pointer-heavy structures when possible

**Kỹ năng Go cần dùng:** Custom data structure implementation, pointer manipulation, randomized algorithms (`math/rand`), generic programming (Go 1.18+ generics), benchmark-driven development, memory profiling

---

### Challenge 3: AOF Persistence + Background Rewrite — Crash-Safe Durability

**Vấn đề:** AOF (Append-Only File) ghi mọi write command vào disk. Sau lâu dài, AOF file rất lớn (chứa cả SET + DELETE cho cùng key). Cần "rewrite" AOF — tạo file mới chỉ chứa current state — mà **không block** command processing.

**Yêu cầu kỹ thuật:**
- **AOF Write path:**
  - Mỗi write command → append RESP format to `bufio.Writer`
  - fsync policy: `always` (safe, slow), `everysec` (balanced), `no` (fast, unsafe)
  - `everysec`: background goroutine calls `file.Sync()` mỗi giây
- **AOF Recovery (on startup):**
  - Read AOF file line by line → parse RESP → execute commands → rebuild state
  - Handle truncated file (crash mid-write): detect invalid RESP → truncate to last valid command
- **AOF Rewrite (background compaction):**
  - Step 1: Snapshot current key-value store
  - Step 2: Write snapshot as series of SET/HSET/ZADD commands to temp file
  - Step 3: While writing, new commands also append to a "rewrite buffer"
  - Step 4: When snapshot done → append rewrite buffer to temp file
  - Step 5: Atomic rename temp file → AOF file
  - **Critical:** Step 2-3 happen concurrently — need copy-on-write hoặc immutable snapshot
- **Go-specific challenge:**
  - Redis dùng `fork()` cho COW snapshot — Go **không thể fork safely** (multiple threads)
  - Alternative 1: Serialize snapshot in background goroutine with `sync.RWMutex` (read lock during iteration)
  - Alternative 2: Copy-on-write map (immutable snapshots)
  - Alternative 3: Use `os/exec` to spawn child process (not goroutine) for snapshot
- **RDB Snapshot** (simpler persistence):
  - Binary serialization of entire dataset
  - Periodic save: `save 60 1000` (save if 1000 keys changed in 60s)
  - Background save: same challenge as AOF rewrite

**Kỹ năng Go cần dùng:** File I/O (`os.File`, `bufio.Writer`), `syscall.Fsync`, atomic file operations (`os.Rename`), `sync.RWMutex`, COW data structures, RESP serialization/deserialization, error recovery patterns

---

## 6. Milestones

### Milestone 1: RESP Protocol + Basic Commands (Tuần 1-2)

- TCP server: accept connections, goroutine per client
- RESP parser: decode requests, encode responses
- Event loop: single-goroutine command processor
- Implement commands: PING, SET, GET, DEL, EXISTS, EXPIRE, TTL, KEYS
- Key expiry: lazy expiry on access
- **Test:** Connect with `redis-cli`, verify basic operations work

### Milestone 2: Data Structures (Tuần 3-5)

- List: LPUSH, RPUSH, LPOP, RPOP, LRANGE, LLEN (doubly-linked list)
- Hash: HSET, HGET, HDEL, HGETALL, HLEN (nested map)
- Set: SADD, SREM, SMEMBERS, SISMEMBER, SINTER, SUNION (map-based set)
- Sorted Set: ZADD, ZREM, ZRANGE, ZRANGEBYSCORE, ZRANK (skip list)
- Skip List: implement from scratch with unit tests
- **Benchmark:** `redis-benchmark` — compare ops/s vs real Redis

### Milestone 3: Persistence + Eviction (Tuần 6-7)

- AOF: append write commands, recovery on startup
- AOF rewrite: background compaction without blocking
- RDB: binary snapshot, periodic save
- Eviction: LRU (approximate), LFU, maxmemory enforcement
- Active expiry: background random sampling
- **Test:** Kill server mid-operation, restart, verify data recovery

### Milestone 4: Replication + Advanced Features (Tuần 8-10)

- Master-Replica: initial sync (RDB transfer) + command propagation
- Pub/Sub: SUBSCRIBE, PUBLISH, PSUBSCRIBE
- Lua scripting: EVAL command with `gopher-lua`
- Pipeline support: batch command processing
- INFO command: server stats, memory usage, replication status
- **Deliverable:** Run `redis-benchmark`, show performance comparison with real Redis
- **Bonus:** Implement MULTI/EXEC (transactions)

---

## 7. Điểm Nổi Bật Cho Portfolio

- **Absolute deepest project** — hiểu database internals ở mức fundamental
- **Data structure expertise** — Skip List, HashMap internals, LRU/LFU
- **Protocol engineering** — build wire-compatible protocol from scratch
- **Production patterns** — persistence, replication, crash recovery
- **Interview gold** — "Tôi đã tự build Redis" là câu trả lời đỉnh nhất

---

> **Ghi chú:** Dự án này không map trực tiếp với một công ty cụ thể, mà showcase **depth of understanding** mà mọi Staff/Principal Engineer đều cần. Kiến thức về cache internals applicable everywhere: VNPay (Redis cluster tuning), Shopee (cache strategy), VNG (storage engine design).
