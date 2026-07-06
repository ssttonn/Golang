# 🏗️ Dự Án 5: Multi-Tenant Distributed Rate Limiter & API Gateway — "GoGuard"

## Domain: Platform Infrastructure / API Management

---

## 1. Bối Cảnh & Mô Tả

Xây dựng một **high-performance, distributed Rate Limiter** dưới dạng **sidecar service** hoặc **API Gateway middleware**, tương tự Envoy RateLimit Service, Kong Rate Limiting, hoặc Cloudflare's rate limiter. Hệ thống phải:

- Hỗ trợ **multi-tenant rate limiting** với configurable policies per tenant/API key
- Implement nhiều **rate limiting algorithms**: Token Bucket, Sliding Window Log, Sliding Window Counter, Fixed Window
- **Distributed counting** — consistent rate limiting across multiple gateway instances
- **Near-zero latency overhead** — ≤ 1ms per rate limit check
- **Dynamic configuration** — update rate limit rules without restart/redeploy
- **Quota management** — monthly/daily quota tracking per tenant

Đây là bài toán tưởng đơn giản nhưng cực kỳ khó ở scale: distributed counting, clock skew, và hot-key problem.

---

## 2. Chỉ Số Chịu Tải (SLAs)

| Metric | Target |
|---|---|
| **Rate Limit Checks/second** | 2,000,000 checks/second (across cluster) |
| **p50 Latency per check** | ≤ 0.5ms |
| **p99 Latency per check** | ≤ 2ms |
| **Accuracy** | ≤ 1% error margin (cho phép ±1% overshoot) |
| **Tenants** | 100,000 concurrent tenants |
| **Rules** | 500,000 active rate limit rules |
| **Config Update Propagation** | ≤ 5 giây từ update đến enforcement |
| **Availability** | 99.99% (fail-open khi rate limiter down) |
| **Memory per Instance** | ≤ 2GB cho 500K rules |

---

## 3. Tech Stack

| Layer | Technology | Lý Do |
|---|---|---|
| **Language** | Go 1.23+ | Lock-free atomic operations, minimal GC pause |
| **API** | gRPC (Envoy RLS compatible) + REST (management) | gRPC cho inline check (Envoy integration); REST cho admin |
| **Local Counter** | In-process (sync/atomic + custom data structures) | Zero-network-hop cho hot path |
| **Distributed Counter** | Redis Cluster 7.x (Lua scripting) | Distributed counting with atomic operations |
| **Configuration Store** | etcd 3.5 | Watch API cho real-time config propagation |
| **Quota Database** | PostgreSQL 16 | Persistent quota tracking, billing integration |
| **Config UI** | React (hoặc đơn giản hơn: Go template-based admin) | Rule management dashboard |
| **Monitoring** | Prometheus + Grafana | Rate limit hit/miss metrics, latency percentiles |
| **Deployment** | Kubernetes DaemonSet (sidecar) hoặc Deployment | Co-located with API gateway |
| **Protocol** | Envoy External Authorization / Rate Limit gRPC v3 | Industry standard, plug-and-play with Envoy/Istio |

---

## 4. Kiến Trúc Hệ Thống

### 4.1 High-Level Architecture

```
                    ┌──────────────────────────────────┐
                    │         etcd Cluster              │
                    │    (Rate Limit Rules Config)      │
                    └───────────┬───────────────────────┘
                                │ Watch API
         ┌──────────────────────┼──────────────────────┐
         │                      │                      │
┌────────▼────────┐   ┌────────▼────────┐   ┌────────▼────────┐
│  Rate Limiter   │   │  Rate Limiter   │   │  Rate Limiter   │
│   Instance 1    │   │   Instance 2    │   │   Instance 3    │
│                 │   │                 │   │                 │
│ ┌─────────────┐ │   │ ┌─────────────┐ │   │ ┌─────────────┐ │
│ │ Local Cache │ │   │ │ Local Cache │ │   │ │ Local Cache │ │
│ │ (L1 Counter)│ │   │ │ (L1 Counter)│ │   │ │ (L1 Counter)│ │
│ └──────┬──────┘ │   │ └──────┬──────┘ │   │ └──────┬──────┘ │
│        │        │   │        │        │   │        │        │
│ ┌──────▼──────┐ │   │ ┌──────▼──────┐ │   │ ┌──────▼──────┐ │
│ │ Sync Agent  │ │   │ │ Sync Agent  │ │   │ │ Sync Agent  │ │
│ │(Periodic)   │ │   │ │(Periodic)   │ │   │ │(Periodic)   │ │
│ └──────┬──────┘ │   │ └──────┬──────┘ │   │ └──────┬──────┘ │
└────────┼────────┘   └────────┼────────┘   └────────┼────────┘
         │                     │                      │
         └─────────────────────┼──────────────────────┘
                               │
                    ┌──────────▼──────────┐
                    │    Redis Cluster     │
                    │  (L2 Global Counter) │
                    └──────────┬──────────┘
                               │
                    ┌──────────▼──────────┐
                    │    PostgreSQL        │
                    │ (Quota Persistence)  │
                    └─────────────────────┘

Integration with API Gateway:
┌────────┐     ┌─────────┐     ┌──────────────┐     ┌──────────┐
│ Client │────▶│ Envoy/  │────▶│ Rate Limiter │────▶│ Backend  │
│        │◀────│ Gateway │◀────│ (gRPC check) │     │ Service  │
└────────┘     └─────────┘     └──────────────┘     └──────────┘
```

### 4.2 Data Flow

```
=== Rate Limit Check (Hot Path — ≤ 1ms budget) ===

1. [Envoy/Gateway] ──gRPC──▶ [Rate Limiter]
   Request: {domain: "api.myapp.com", descriptors: [{key: "tenant", value: "tenant-123"}, {key: "endpoint", value: "/v1/orders"}]}

2. [Rate Limiter] xử lý:
   a. Rule Matching (in-memory, O(1) hash lookup):
      descriptor → rule: "tenant-123:/v1/orders → 1000 req/min, sliding_window"
   
   b. L1 Local Counter Check (zero network hop):
      atomic.AddInt64(&localCounter[key], 1)
      Nếu localCounter < localLimit (= globalLimit / numInstances):
      → ALLOW immediately (fast path, ~100ns)
   
   c. Nếu localCounter ≥ localLimit (need global check):
      → L2 Redis Check (Lua script, ~0.5ms):
        EVAL sliding_window.lua key window_size limit now
        → Return: {allowed: true/false, remaining: N, reset_at: T}

3. [Rate Limiter] ──gRPC response──▶ [Envoy/Gateway]
   Response: {code: OK/OVER_LIMIT, headers: {X-RateLimit-Remaining, X-RateLimit-Reset}}

4. [Envoy] → If OK: forward to backend. If OVER_LIMIT: return 429 Too Many Requests.

=== Periodic Sync (Background, mỗi 200ms) ===

1. [Sync Agent] trên mỗi instance:
   a. Collect local counter deltas since last sync
   b. Redis Pipeline:
      INCRBY global_counter:{key} {delta}
      GET global_counter:{key}
   c. Update local view of global state
   d. Adjust local limits based on global usage

=== Config Update Flow ===

1. [Admin] ──REST POST──▶ [Rate Limiter Management API]
2. [Management API] ──PUT──▶ [etcd]: /config/rules/{tenant_id}
3. [etcd Watch] ──notify──▶ [All Rate Limiter Instances]
4. Each instance: atomically swap rule set (copy-on-write)
5. New rules take effect within 5 seconds

=== Quota Management Flow ===

1. [Daily Cron Job]:
   a. Aggregate daily usage from Redis → PostgreSQL
   b. Check quota limits per tenant
   c. Nếu tenant vượt quota → update etcd rule: rate=0 (block)
   d. Generate billing event → Kafka

2. [Monthly Reset]:
   a. Reset quota counters
   b. Restore rate limits
```

### 4.3 Rate Limiting Algorithms — Implementation Details

```
┌────────────────────────────────────────────────────────────┐
│ Algorithm           │ Use Case              │ Trade-offs   │
├─────────────────────┼───────────────────────┼──────────────┤
│ Token Bucket        │ Bursty traffic        │ Allows burst │
│                     │ (API general use)     │ up to bucket │
│                     │                       │ size         │
├─────────────────────┼───────────────────────┼──────────────┤
│ Sliding Window Log  │ Exact counting        │ High memory  │
│                     │ (Fraud prevention)    │ O(n) per key │
├─────────────────────┼───────────────────────┼──────────────┤
│ Sliding Window      │ Balanced accuracy     │ ~0.003% err  │
│ Counter             │ (Most API limiting)   │ Low memory   │
├─────────────────────┼───────────────────────┼──────────────┤
│ Fixed Window        │ Simple, fast          │ Boundary     │
│                     │ (Non-critical paths)  │ burst issue  │
├─────────────────────┼───────────────────────┼──────────────┤
│ Adaptive            │ Auto-adjust based on  │ Complex      │
│                     │ backend health        │ implementation│
└────────────────────────────────────────────────────────────┘
```

### 4.4 Microservices Breakdown

| Service | Responsibility |
|---|---|
| **Rate Limiter Core** | gRPC server, rule matching, local/distributed counting |
| **Config Watcher** | etcd watch, rule deserialization, atomic rule swap |
| **Sync Agent** | Periodic local→Redis counter synchronization |
| **Management API** | REST API for CRUD rules, tenant management |
| **Quota Service** | Daily/monthly quota aggregation, billing events |
| **Admin Dashboard** | Rule editor, real-time rate limit metrics viewer |

---

## 5. Core Golang Challenges

### Challenge 1: Lock-Free Local Counter — Sharded Atomic Counters với Zero Contention

**Vấn đề:** 2M checks/second trên single instance. Mỗi check phải increment counter. Nếu dùng `sync.Mutex` → contention giữa goroutines → throughput collapse. Ngay cả `sync/atomic` trên single counter cũng bị false sharing trên multi-core CPU.

**Yêu cầu kỹ thuật:**
- Implement **Sharded Counter** (tương tự Java's `LongAdder`):
  - N counter shards (N = GOMAXPROCS)
  - Mỗi goroutine hash vào shard riêng → **zero cross-core contention**
  - Sum tất cả shards khi cần đọc total count
  - Mỗi shard padded đến 64 bytes (cache line size) → **tránh false sharing**
- **Counter per rate limit key:**
  - HashMap: `key → *ShardedCounter`
  - Dùng `sync.Map` hoặc custom concurrent hashmap
  - GC old counters khi window expire (background goroutine)
- **Memory layout optimization:**
  - Pre-allocate counter arrays
  - `sync.Pool` cho temporary objects
  - Cache line padding: `type paddedCounter struct { value atomic.Int64; _ [56]byte }`
- **Benchmark target:** ≤ 50ns per counter increment trên 16-core machine

**Kỹ năng Go cần dùng:** `sync/atomic`, `unsafe.Sizeof`, cache line padding, `runtime.GOMAXPROCS`, `runtime_procPin` (internal), memory alignment, pprof CPU profiling, benchmarking với `testing.B`

---

### Challenge 2: Sliding Window Counter — Distributed Implementation với Redis Lua

**Vấn đề:** Sliding Window Counter cần track requests trong window chính xác (ví dụ: "1000 requests trong 60 giây qua"). Window liên tục trượt, không phải fixed boundary. Implementation phải atomic trên Redis (concurrent requests từ multiple instances).

**Yêu cầu kỹ thuật:**
- **Sliding Window Counter algorithm:**
  ```
  Chia 60s window thành 6 sub-windows (10s mỗi sub)
  Total count = sum(sub_windows trong current sliding window)
  Weighted: sub-window ở boundary × (overlap fraction)
  ```
- **Redis Lua script (atomic):**
  ```lua
  -- Inputs: key, window_size, sub_window_size, limit, now
  -- 1. Increment current sub-window: HINCRBY key:hash sub_key 1
  -- 2. Set expiry: EXPIRE key (window_size * 2)
  -- 3. Sum all sub-windows in current window
  -- 4. Apply weighted calculation for boundary sub-window
  -- 5. Return: allowed, current_count, remaining, reset_time
  ```
- **Challenges:**
  - Clock skew giữa instances → dùng Redis server time (`redis.call('TIME')`)
  - Hot key problem: single key cho popular tenant → Redis single-thread bottleneck
  - Solution: key sharding (`tenant:shard_0`, `tenant:shard_1`) + local aggregation
- **Lua script testing:** Embed Lua scripts vào Go binary, test với miniredis

**Kỹ năng Go cần dùng:** Redis Lua scripting (via `go-redis/redis` EvalSha), `embed` package cho Lua scripts, `time.Now()` precision, `hash/fnv` cho key sharding, integration testing with `miniredis`

---

### Challenge 3: Config Hot-Reload — Lock-Free Rule Swapping

**Vấn đề:** 500K active rules, được query 2M lần/giây. Admin update rule → phải propagate tới tất cả instances mà **không block hot path**. Nếu dùng RWMutex → read contention ở 2M RPS.

**Yêu cầu kỹ thuật:**
- **Copy-on-Write (COW) pattern:**
  - Rules stored trong immutable `*RuleSet` struct
  - `atomic.Value` store pointer tới current RuleSet
  - Config update: build new RuleSet → `atomic.Value.Store(newRuleSet)`
  - Hot path: `atomic.Value.Load().(*RuleSet)` → zero-lock read
  - Old RuleSet garbage collected sau khi tất cả in-flight requests hoàn thành
- **etcd Watch implementation:**
  - Long-lived Watch stream cho `/config/rules/` prefix
  - Handle watch events: PUT (add/update rule), DELETE (remove rule)
  - Batch updates: collect changes trong 100ms window → apply all at once
  - Reconnection logic khi etcd connection drops
- **Rule indexing:**
  - Trie hoặc HashMap cho rule lookup by descriptor
  - O(1) lookup cho exact match, O(k) cho prefix match
  - Immutable trie → thread-safe by design

**Kỹ năng Go cần dùng:** `atomic.Value`, copy-on-write pattern, etcd `clientv3.Watch`, Trie data structure, `sync.RWMutex` (cho comparison benchmarking), immutable data structure design

---

## 6. Milestones

### Milestone 1: Core Rate Limiter + Algorithms (Tuần 1-2)

- Implement 4 rate limiting algorithms: Token Bucket, Fixed Window, Sliding Window Log, Sliding Window Counter
- In-memory only, single instance
- gRPC server compatible với Envoy RLS protocol
- Unit test mỗi algorithm: burst behavior, window boundary, accuracy
- **Benchmark:** 1M checks/second trên single core

### Milestone 2: Distributed Counting + Redis (Tuần 3-4)

- Redis Lua scripts cho distributed sliding window
- Two-layer architecture: L1 local + L2 Redis
- Periodic sync agent
- Sharded atomic counter implementation
- **Benchmark:** Compare latency: local-only vs local+Redis
- **Test:** Multiple instances, verify global rate limit accuracy ±1%

### Milestone 3: Config Management + Multi-tenant (Tuần 5-6)

- etcd integration: store rules, Watch for changes
- Atomic rule swapping (COW pattern)
- Multi-tenant support: per-tenant rules, per-endpoint rules
- Hierarchical rules: global → tenant → endpoint (inheritance)
- REST Management API: CRUD rules
- **Test:** Update rule via API → verify enforcement ≤ 5s across all instances

### Milestone 4: Production Features + Observability (Tuần 7-8)

- Quota management: daily/monthly limits
- Adaptive rate limiting: adjust based on backend health (circuit breaker integration)
- Response headers: `X-RateLimit-Limit`, `X-RateLimit-Remaining`, `X-RateLimit-Reset`
- Prometheus metrics: hit rate, miss rate, latency histogram per tenant
- Grafana dashboard: real-time rate limit monitoring
- Integration test with Envoy proxy
- **Deliverable:** Deploy với Envoy, demo rate limiting on sample API

---

## 7. Điểm Nổi Bật Cho Portfolio

- **Systems programming:** Cache line padding, atomic operations, zero-alloc hot paths
- **Algorithm expertise:** Multiple rate limiting algorithms, trade-off analysis
- **Distributed systems:** Distributed counting, consistency vs. availability trade-offs
- **Industry-standard integration:** Envoy RLS protocol, Kubernetes-ready

---

> **Ghi chú:** Rate limiting là component core ở mọi công ty: Shopee (API gateway), VNG (ZaloPay rate control), Tiki (flash sale protection), FPT (cloud gateway). Hiểu sâu distributed rate limiting là differentiator mạnh.
