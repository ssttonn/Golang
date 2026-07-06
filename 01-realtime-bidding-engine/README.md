# 🏗️ Dự Án 1: Real-time Bidding (RTB) Engine

## Domain: AdTech — Programmatic Advertising

---

## 1. Bối Cảnh & Mô Tả

Xây dựng một **Real-time Bidding Engine** — trái tim của hệ thống quảng cáo tự động (Programmatic Advertising). Khi một user truy cập website/app, một **bid request** được gửi từ Ad Exchange đến hệ thống của bạn. Engine phải quyết định có đấu giá (bid) cho impression đó hay không, với giá bao nhiêu, và trả về response **trong vòng 100ms** (theo chuẩn OpenRTB).

Đây là một trong những bài toán đòi hỏi latency cực thấp nhất trong ngành backend, nơi mỗi millisecond đều ảnh hưởng đến revenue.

---

## 2. Chỉ Số Chịu Tải (SLAs)

| Metric | Target |
|---|---|
| **Peak RPS** | 500,000 bid requests/second |
| **p50 Latency** | ≤ 10ms |
| **p99 Latency** | ≤ 50ms |
| **Timeout (hard)** | 100ms (bid bị loại nếu vượt) |
| **Availability** | 99.95% |
| **Bid Decision Throughput** | Evaluate 50+ campaigns per bid request |
| **Daily Data Volume** | ~50 tỷ bid requests, ~500GB bid logs/ngày |
| **Win Rate Tracking** | Real-time aggregation, delay ≤ 5s |

---

## 3. Tech Stack

| Layer | Technology | Lý Do |
|---|---|---|
| **Language** | Go 1.23+ | Zero-allocation hot path, goroutine-per-request model |
| **Protocol** | HTTP/2 (OpenRTB 2.6) + gRPC (internal) | OpenRTB chuẩn ngành dùng HTTP; internal dùng gRPC cho low-latency |
| **Campaign Store** | Redis Cluster (7.x) | In-memory lookup cho campaign targeting rules, budget pacing |
| **User Profile Store** | ScyllaDB (hoặc Cassandra) | Wide-column store cho user segment data, high write throughput |
| **Bid Logging** | Apache Kafka 3.x → ClickHouse | Async logging bid events; ClickHouse cho OLAP analytics |
| **Feature Store** | Redis + Local LRU Cache (in-process) | Two-layer cache: L1 local (zero network hop), L2 Redis |
| **ML Model Serving** | ONNX Runtime (embedded in Go via CGo) hoặc gRPC call to TensorFlow Serving | CTR/CVR prediction |
| **Rate Limiter** | Token Bucket (in-process) | Budget pacing per campaign |
| **Monitoring** | Prometheus + Grafana + Jaeger | Metrics, dashboards, distributed tracing |
| **Orchestration** | Kubernetes (EKS/GKE) + Istio | Service mesh, canary deployments |
| **Config Management** | etcd / Consul | Dynamic campaign config reload without restart |

---

## 4. Kiến Trúc Hệ Thống

### 4.1 High-Level Architecture

```
┌──────────────┐     ┌─────────────────────────────────────────────────────────────┐
│  Ad Exchange │────▶│                    Load Balancer (L4/L7)                    │
│  (SSP/DSP)   │◀────│                    (NGINX / Envoy)                         │
└──────────────┘     └─────────────┬──────────────┬──────────────┬────────────────┘
                                   │              │              │
                          ┌────────▼───┐  ┌───────▼────┐  ┌─────▼──────┐
                          │ Bidder Pod │  │ Bidder Pod │  │ Bidder Pod │
                          │  (Go App)  │  │  (Go App)  │  │  (Go App)  │
                          └─────┬──────┘  └─────┬──────┘  └─────┬──────┘
                                │               │               │
              ┌─────────────────┼───────────────┼───────────────┼─────────────┐
              │                 │               │               │             │
     ┌────────▼────┐  ┌────────▼────┐  ┌───────▼──────┐  ┌────▼─────┐  ┌───▼────┐
     │ Redis       │  │ ScyllaDB    │  │ ML Model     │  │  Kafka   │  │  etcd  │
     │ Cluster     │  │ Cluster     │  │ Service      │  │ Cluster  │  │        │
     │ (Campaign)  │  │ (User Prof) │  │ (CTR Pred)   │  │ (Logs)   │  │(Config)│
     └─────────────┘  └─────────────┘  └──────────────┘  └────┬─────┘  └────────┘
                                                               │
                                                        ┌──────▼──────┐
                                                        │ ClickHouse  │
                                                        │ (Analytics) │
                                                        └─────────────┘
```

### 4.2 Data Flow (Critical Path — Bid Request Processing)

```
1. [Ad Exchange] ──HTTP POST /bid──▶ [Load Balancer]
2. [Load Balancer] ──▶ [Bidder Pod] (consistent hashing by request ID)
3. [Bidder Pod] xử lý:
   a. Parse OpenRTB Bid Request (JSON → struct, zero-alloc deserialization)
   b. Parallel Fan-out (3 goroutines, context.WithTimeout 80ms):
      ├─ Goroutine 1: Redis GET → Campaign targeting rules + remaining budget
      ├─ Goroutine 2: ScyllaDB GET → User profile/segments
      └─ Goroutine 3: Local LRU Cache → Feature vector cho ML
   c. Filter campaigns: Targeting match (geo, device, user segment)
   d. ML Scoring: CTR prediction per matched campaign (ONNX local inference)
   e. Bid Price Calculation: Second-price auction logic + budget pacing
   f. Select winning campaign
   g. Build OpenRTB Bid Response
4. [Bidder Pod] ──HTTP 200 (Bid Response)──▶ [Ad Exchange]
5. [Bidder Pod] ──async──▶ [Kafka] (bid log event: request, response, latency)
6. [Kafka Consumer] ──batch──▶ [ClickHouse] (analytics pipeline)
```

### 4.3 Microservices Breakdown

| Service | Responsibility |
|---|---|
| **Bidder Service** | Core bidding logic, OpenRTB protocol handling, campaign filtering, bid pricing |
| **Campaign Manager** | CRUD campaigns, budget management, targeting rules. Sync to Redis via pub/sub |
| **User Profile Service** | Ingest user events, build user segments, serve user profiles |
| **ML Inference Service** | Host CTR/CVR models, serve prediction requests (hoặc embedded ONNX) |
| **Analytics Pipeline** | Kafka consumers → ClickHouse ingestion, dashboard aggregation |
| **Budget Pacing Service** | Distributed rate limiter, đảm bảo campaign không overspend |
| **Win Notification Handler** | Nhận win notice từ Ad Exchange, update campaign stats |

---

## 5. Core Golang Challenges

### Challenge 1: Zero-Allocation Hot Path — Object Pooling & GC Pressure

**Vấn đề:** Với 500K RPS, mỗi request tạo ra hàng chục allocations (parse JSON, build response, intermediate structs). GC pause dù chỉ 1ms cũng gây p99 latency spike, vi phạm SLA 50ms.

**Yêu cầu kỹ thuật:**
- Sử dụng `sync.Pool` cho tất cả hot-path objects: `BidRequest`, `BidResponse`, feature vectors, byte buffers
- Implement custom JSON deserializer sử dụng `jsoniter` hoặc hand-written parser để tránh `reflect`
- Pre-allocate slice capacity: campaign filter results, bid candidates
- Sử dụng `arena` package (Go 1.20+ experimental) hoặc manual memory management cho request-scoped allocations
- **Benchmark target:** ≤ 2 allocations per bid request trên hot path
- Set `GOGC` và `GOMEMLIMIT` phù hợp để control GC frequency

**Kỹ năng Go cần dùng:** `sync.Pool`, `unsafe.Pointer` (cẩn thận), `runtime.MemStats`, `pprof`, `GOGC` tuning, escape analysis (`go build -gcflags="-m"`)

---

### Challenge 2: Parallel Fan-out với Strict Timeout & Graceful Degradation

**Vấn đề:** Mỗi bid request cần query 3 data sources song song (Redis, ScyllaDB, ML). Nếu bất kỳ source nào chậm, phải graceful degrade (bid với incomplete data) thay vì timeout cả request. Total budget chỉ có 80ms cho tất cả I/O.

**Yêu cầu kỹ thuật:**
- Implement fan-out pattern với `context.WithTimeout` và `errgroup` (hoặc custom)
- Mỗi goroutine phải respect context cancellation — **không để goroutine leak**
- Implement **partial result handling**: nếu Redis trả về nhưng ScyllaDB timeout → vẫn bid với limited targeting
- Circuit breaker pattern cho mỗi downstream dependency (dùng `gobreaker` hoặc custom)
- **Critical:** Channel direction constraints, select với default case cho non-blocking operations

**Kỹ năng Go cần dùng:** `context.Context`, `errgroup.Group`, `select` statement, channel patterns, `time.AfterFunc`, circuit breaker implementation

---

### Challenge 3: Lock-Free Budget Pacing — Concurrent Shared State

**Vấn đề:** Mỗi campaign có daily budget (ví dụ: $10,000/ngày). 500K RPS có thể bid cho cùng campaign đồng thời trên nhiều Bidder Pods. Phải đảm bảo **không overspend** mà **không dùng distributed lock** (quá chậm).

**Yêu cầu kỹ thuật:**
- Local atomic counter (`sync/atomic`) cho approximate budget tracking per pod
- Periodic sync với Redis (INCRBY) mỗi 100ms để reconcile budget across pods
- Implement **Token Bucket** hoặc **Leaky Bucket** rate limiter in-process
- Handle race condition: 2 pods cùng bid → cùng win → overspend. Giải pháp: Redis Lua script cho atomic check-and-decrement
- `atomic.Int64` cho fast counter, tránh mutex hoàn toàn trên hot path

**Kỹ năng Go cần dùng:** `sync/atomic`, `atomic.Int64`, Redis Lua scripting, `sync.Map` (cho campaign lookup), lock-free data structures

---

## 6. Milestones

### Milestone 1: Core Bidder Server + OpenRTB Protocol (Tuần 1-2)

- Setup Go project với clean architecture (domain/usecase/infra layers)
- Implement HTTP/2 server (hoặc `fasthttp`) handle OpenRTB 2.6 bid request
- Parse bid request JSON → domain struct (dùng `jsoniter`, benchmark vs `encoding/json`)
- Build mock bid response
- **Benchmark:** Load test với `vegeta` hoặc `wrk`, target 100K RPS trên single instance
- Profile với `pprof`, tối ưu allocations

### Milestone 2: Campaign Filtering + Fan-out Pattern (Tuần 3-4)

- Integrate Redis Cluster: load campaign targeting rules
- Implement parallel fan-out: Redis + ScyllaDB + Local cache
- Context timeout management (80ms budget)
- Campaign matching logic: geo, device type, user segment
- Circuit breaker cho external dependencies
- **Test:** Chaos testing — kill Redis node, verify graceful degradation

### Milestone 3: Bid Pricing + Budget Pacing (Tuần 5-6)

- Implement second-price auction logic
- Build in-process Token Bucket rate limiter
- Atomic budget counter + periodic Redis sync
- Redis Lua script cho distributed budget check
- Integration test: simulate concurrent bids cho cùng campaign, verify no overspend
- **Benchmark:** Race detector (`go test -race`), verify zero data races

### Milestone 4: Async Pipeline + Observability (Tuần 7-8)

- Kafka producer: async bid logging (batched, non-blocking)
- ClickHouse consumer: batch insert bid events
- Prometheus metrics: bid latency histogram, win rate, budget utilization
- Distributed tracing với Jaeger (inject trace ID vào bid flow)
- End-to-end load test: 500K RPS sustained, monitor p99 latency
- **Deliverable:** Grafana dashboard showing system performance

---

## 7. Điểm Nổi Bật Cho Portfolio

- **Ultra-low latency:** Chứng minh khả năng optimize Go ở mức sub-millisecond
- **Production-grade patterns:** Circuit breaker, graceful degradation, budget pacing
- **Observability:** Full tracing + metrics pipeline
- **Domain expertise:** OpenRTB protocol — niche và high-value trong AdTech

---

> **Ghi chú:** Dự án này map trực tiếp với các vị trí ở VNPay (payment gateway latency), Cốc Cốc (ad serving), và các công ty AdTech như Ants Programmatic, CleverAds.
