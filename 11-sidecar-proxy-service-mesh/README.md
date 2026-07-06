# 🏗️ Dự Án 11: Sidecar Proxy & Mini Service Mesh — "GoMesh"

## Domain: Platform Infrastructure — Service Mesh Data Plane

---

## 1. Bối Cảnh & Mô Tả

Xây dựng một **Sidecar Proxy** — data plane component cho service mesh, tương tự **Envoy Proxy**, **Linkerd-proxy**, hoặc **MOSN (Alibaba)**. Mỗi microservice có 1 sidecar proxy chạy alongside, xử lý:

- **L4/L7 Proxying** — transparent TCP/HTTP forwarding
- **Load Balancing** — Round Robin, Weighted, Least Connections, Consistent Hashing
- **Service Discovery** — dynamic upstream resolution
- **Circuit Breaking** — protect downstream services from cascading failures
- **Retry + Timeout** — automatic retry với configurable policies
- **mTLS Termination** — mutual TLS giữa services
- **Observability** — metrics, access logs, distributed tracing injection
- **Rate Limiting** — per-service, per-route request limiting

Đây là dự án thuần **networking + systems programming** — working ở layer thấp nhất của application stack.

---

## 2. Chỉ Số Chịu Tải (SLAs)

| Metric | Target |
|---|---|
| **Proxy Throughput** | 50,000 RPS per sidecar |
| **Added Latency (p50)** | ≤ 0.5ms (proxy overhead) |
| **Added Latency (p99)** | ≤ 2ms |
| **Concurrent Connections** | 10,000 per sidecar |
| **Connection Pool Size** | 100 connections per upstream |
| **Memory Usage** | ≤ 50MB per sidecar |
| **CPU Usage** | ≤ 0.1 core per sidecar (idle), ≤ 0.5 core (peak) |
| **Config Reload** | ≤ 1 giây, zero downtime |
| **mTLS Handshake** | ≤ 5ms |
| **Health Check Interval** | Configurable, default 5s |

---

## 3. Tech Stack

| Layer | Technology | Lý Do |
|---|---|---|
| **Language** | Go 1.23+ | `net` package, goroutine-per-connection, TLS native support |
| **Network** | `net.Listener`, `net.Conn`, `net/http` | Low-level TCP + high-level HTTP |
| **TLS** | `crypto/tls` | Native Go TLS, mTLS support |
| **Service Discovery** | Consul / etcd / Kubernetes API | Dynamic upstream resolution |
| **Configuration** | xDS Protocol (gRPC) hoặc YAML + file watcher | Envoy-compatible control plane |
| **Metrics** | Prometheus (pull-based) | Standard service mesh metrics |
| **Tracing** | OpenTelemetry SDK | Inject/propagate trace headers |
| **Access Log** | Structured JSON → stdout | Kubernetes-friendly logging |
| **Health Check** | HTTP / TCP / gRPC health check | Active upstream monitoring |
| **Admin** | HTTP admin API (:9901) | Runtime config, stats, debug endpoints |

---

## 4. Kiến Trúc Hệ Thống

### 4.1 High-Level Architecture — Service Mesh

```
┌──────────────────────────────────────────────────────────┐
│                    Kubernetes Cluster                      │
│                                                           │
│  ┌─────────────────────┐    ┌─────────────────────┐      │
│  │       Pod A          │    │       Pod B          │      │
│  │  ┌───────────────┐   │    │  ┌───────────────┐   │      │
│  │  │  Service A     │   │    │  │  Service B     │   │      │
│  │  │  (App Code)    │   │    │  │  (App Code)    │   │      │
│  │  └───────┬───────┘   │    │  └───────▲───────┘   │      │
│  │          │localhost   │    │          │localhost   │      │
│  │  ┌───────▼───────┐   │    │  ┌───────┴───────┐   │      │
│  │  │  GoMesh       │   │    │  │  GoMesh       │   │      │
│  │  │  Sidecar      │◀──┼────┼──│  Sidecar      │   │      │
│  │  │  Proxy        │──┼────┼──▶│  Proxy        │   │      │
│  │  └───────────────┘   │    │  └───────────────┘   │      │
│  └─────────────────────┘    └─────────────────────┘      │
│                                                           │
│  ┌──────────────────────────────────────────────┐        │
│  │            Control Plane                      │        │
│  │  ┌──────────┐  ┌──────────┐  ┌────────────┐  │        │
│  │  │  Config  │  │  Service │  │Certificate │  │        │
│  │  │  Server  │  │ Registry │  │  Authority │  │        │
│  │  │  (xDS)   │  │ (Consul) │  │  (CA)      │  │        │
│  │  └──────────┘  └──────────┘  └────────────┘  │        │
│  └──────────────────────────────────────────────┘        │
└──────────────────────────────────────────────────────────┘


Sidecar Internal Architecture:
┌──────────────────────────────────────────────────────┐
│                   GoMesh Sidecar                      │
│                                                       │
│  ┌─────────────────────────────────────────────────┐  │
│  │               Listener Manager                   │  │
│  │  ┌──────────┐  ┌──────────┐  ┌──────────────┐  │  │
│  │  │Inbound   │  │Outbound  │  │  Admin       │  │  │
│  │  │Listener  │  │Listener  │  │  Listener    │  │  │
│  │  │(:15001)  │  │(:15006)  │  │  (:9901)     │  │  │
│  │  └────┬─────┘  └────┬─────┘  └──────────────┘  │  │
│  └───────┼──────────────┼──────────────────────────┘  │
│          │              │                              │
│  ┌───────▼──────────────▼──────────────────────────┐  │
│  │            Filter Chain                          │  │
│  │                                                  │  │
│  │  ┌──────┐  ┌────────┐  ┌───────┐  ┌──────────┐ │  │
│  │  │ mTLS │→│ Rate   │→│Circuit│→│  Router   │ │  │
│  │  │      │  │ Limit  │  │Breaker│  │          │ │  │
│  │  └──────┘  └────────┘  └───────┘  └────┬─────┘ │  │
│  └─────────────────────────────────────────┼───────┘  │
│                                            │          │
│  ┌─────────────────────────────────────────▼───────┐  │
│  │           Connection Pool Manager                │  │
│  │  ┌──────────┐  ┌──────────┐  ┌──────────┐      │  │
│  │  │ Pool:    │  │ Pool:    │  │ Pool:    │      │  │
│  │  │ svc-b   │  │ svc-c   │  │ svc-d   │      │  │
│  │  │ (100)    │  │ (50)     │  │ (200)    │      │  │
│  │  └──────────┘  └──────────┘  └──────────┘      │  │
│  └──────────────────────────────────────────────────┘  │
│                                                        │
│  ┌──────────────────┐  ┌──────────────────────────┐   │
│  │  Health Checker  │  │  Metrics + Tracing       │   │
│  │  (Active probes) │  │  (Prometheus + OTel)     │   │
│  └──────────────────┘  └──────────────────────────┘   │
└────────────────────────────────────────────────────────┘
```

### 4.2 Data Flow

```
=== Outbound Request (Service A → Service B) ===

1. [Service A] ──HTTP GET http://service-b:8080/api/data──▶ [localhost:15006]
   (iptables/NAT redirect outbound traffic to sidecar)

2. [GoMesh Sidecar A] — Outbound Listener:
   a. Accept TCP connection
   b. TLS: nếu target requires mTLS → establish mTLS connection to target sidecar
   c. HTTP parse: extract Host header → "service-b"

3. [Filter Chain] (execute sequentially):
   a. ── Rate Limit Filter ──
      Check: service-b rate limit rule → 1000 req/min
      In-memory counter → ALLOW
   
   b. ── Circuit Breaker Filter ──
      Check: service-b circuit state → CLOSED (healthy)
      If OPEN → return 503 immediately (fail-fast)
   
   c. ── Retry Filter ──
      Configure: max_retries=3, retry_on=[503, connect-failure]
      Wrap downstream call with retry logic
   
   d. ── Router Filter ──
      Service Discovery: Consul GET /v1/health/service/service-b
      → [{addr: "10.0.1.5:8080", weight: 1}, {addr: "10.0.1.6:8080", weight: 2}]
      Load Balancing: Weighted Round Robin → select "10.0.1.6:8080"
   
   e. ── Timeout Filter ──
      Set: context.WithTimeout(ctx, 5*time.Second)

4. [Connection Pool Manager]:
   a. Get connection from pool for "10.0.1.6:8080"
   b. If pool empty → create new TCP connection (with mTLS handshake)
   c. Forward HTTP request through connection
   d. Receive response
   e. Return connection to pool (if keep-alive)

5. [GoMesh Sidecar B] — Inbound Listener:
   a. Receive connection (mTLS verified)
   b. Run inbound filter chain (auth, rate limit)
   c. Forward to localhost:8080 (Service B app)
   d. Return response

6. [GoMesh Sidecar A]:
   a. Receive response from Sidecar B
   b. If 503 → retry filter triggers retry on next endpoint
   c. Record metrics: latency, status_code, upstream
   d. Inject tracing headers (if not present)
   e. Return response to Service A

=== L4 (TCP) Proxy Flow ===

1. Accept TCP connection on listener
2. Read first bytes → detect protocol (HTTP? TLS? raw TCP?)
3. Route based on destination IP:port (from SO_ORIGINAL_DST)
4. Establish upstream connection (from pool)
5. Bidirectional copy: io.Copy(upstream, downstream) + io.Copy(downstream, upstream)
6. Two goroutines doing concurrent io.Copy → zero-copy with splice if possible

=== Health Checking Flow ===

Every 5 seconds per upstream:
1. Send health check probe (HTTP GET /healthz, TCP connect, gRPC health)
2. Track results: healthy if 3/5 recent probes succeed
3. Update endpoint status:
   - HEALTHY → include in load balancing
   - UNHEALTHY → exclude from load balancing, continue probing
4. Report to control plane (optional)
```

### 4.3 Components

| Component | Responsibility |
|---|---|
| **Listener Manager** | Create/manage TCP/HTTP listeners, accept connections |
| **Filter Chain Engine** | Execute filter chain per request, ordering, short-circuit |
| **mTLS Handler** | TLS termination, certificate rotation, mTLS verification |
| **Rate Limiter** | Per-route/per-service token bucket rate limiting |
| **Circuit Breaker** | Track error rates, state machine (CLOSED → OPEN → HALF_OPEN) |
| **Retry Engine** | Configurable retry policies, backoff, retry budgets |
| **Router/Load Balancer** | Route matching, upstream selection, LB algorithms |
| **Connection Pool** | Per-upstream connection pooling, health-aware |
| **Service Discovery Client** | Consul/etcd/K8s API watcher, endpoint cache |
| **Health Checker** | Active health probes, endpoint status tracking |
| **Metrics Collector** | Prometheus metrics: RED (Rate, Error, Duration) |
| **Tracing Propagator** | OpenTelemetry context propagation, span creation |
| **Admin API** | Config dump, stats, profiling endpoints |
| **Config Loader** | xDS gRPC client hoặc file watcher, hot-reload |

---

## 5. Core Golang Challenges

### Challenge 1: Zero-Copy TCP Proxying — Efficient Bidirectional Data Transfer

**Vấn đề:** L4 proxy phải copy data giữa 2 TCP connections (client ↔ upstream). Naive `io.Copy` allocates buffer và copies data through userspace. Ở 50K RPS với large payloads, memory bandwidth trở thành bottleneck.

**Yêu cầu kỹ thuật:**
- **Baseline: `io.Copy` with pooled buffers:**
  - `io.CopyBuffer(dst, src, buf)` — reuse buffer từ `sync.Pool`
  - Buffer size tuning: 32KB optimal cho most workloads
  - Bidirectional: 2 goroutines, `io.Copy` mỗi chiều
- **Optimization: `splice` syscall (Linux):**
  - `syscall.Splice`: zero-copy data transfer between file descriptors
  - Data goes directly from src socket → kernel pipe → dst socket (never touches userspace)
  - Go `net.TCPConn` → `conn.SyscallConn().Control()` → get raw fd → splice
  - **2-3x throughput improvement** cho large transfers
- **Optimization: `io.WriterTo` interface:**
  - `net.TCPConn` implements `io.WriterTo` → `io.Copy` auto-uses `sendfile`/`splice`
  - Check with runtime type assertion before manual syscall
- **Half-close handling:**
  - Client closes write → `CloseWrite` on upstream → upstream drains → `CloseWrite` back
  - Must handle correctly to avoid hanging connections
  - `net.TCPConn.CloseRead()`, `CloseWrite()` — separate from full `Close()`
- **Timeout management:**
  - `SetDeadline` per copy operation
  - Idle timeout: close if no data in both directions for 60s
  - `SetReadDeadline` + reset on activity

**Kỹ năng Go cần dùng:** `io.Copy`, `io.CopyBuffer`, `sync.Pool`, `syscall.Splice` (Linux), `net.TCPConn.SyscallConn`, `net.TCPConn.CloseWrite`, goroutine synchronization cho bidirectional copy, `select` cho timeout

---

### Challenge 2: Connection Pool — Efficient Upstream Connection Management

**Vấn đề:** Mỗi sidecar proxy tới nhiều upstream services. Mỗi upstream cần connection pool. Connection phải reused (keep-alive), health-checked, và properly drained. Go's `net/http.Transport` có built-in pool nhưng cần tuning và customization.

**Yêu cầu kỹ thuật:**
- **Custom Connection Pool:**
  ```go
  type Pool struct {
      maxSize     int
      idleTimeout time.Duration
      conns       chan *PooledConn  // buffered channel = pool
      factory     func() (net.Conn, error)
      active      atomic.Int32     // track active connections
  }
  ```
  - `Get()`: take from channel (non-blocking) → hoặc create new if under limit
  - `Put()`: return to channel → hoặc close if pool full
  - `Discard()`: close bad connection, don't return to pool
- **Health-aware pooling:**
  - Track error count per connection → discard after N errors
  - Background goroutine: check idle connections periodically
  - Remove stale connections (idle > timeout)
- **HTTP/2 connection management:**
  - HTTP/2 multiplexes requests on single connection
  - Pool size = 1 connection per upstream (multiple streams)
  - Stream concurrency limit: `MaxConcurrentStreams`
- **Connection draining (graceful shutdown):**
  - On config change (upstream removed):
    1. Stop sending new requests to this upstream
    2. Wait for in-flight requests to complete (with timeout)
    3. Close connections
  - `sync.WaitGroup` cho in-flight tracking
- **Memory leak prevention:**
  - Response body MUST be fully read and closed (`io.Copy(io.Discard, resp.Body)`)
  - Connection returned to pool only after body consumed
  - Leaked body → connection cannot be reused → pool exhaustion

**Kỹ năng Go cần dùng:** Channel-based pool pattern, `net.Conn` lifecycle, `net/http.Transport` configuration (MaxIdleConns, IdleConnTimeout), `sync.WaitGroup`, `context.Context` for connection timeout, `atomic` for pool stats

---

### Challenge 3: Filter Chain Architecture — Composable Middleware Pipeline

**Vấn đề:** Mỗi request đi qua chain of filters (rate limit → circuit breaker → retry → route). Filters phải composable, configurable, và hot-reloadable. New filters should be addable mà không modify core proxy code.

**Yêu cầu kỹ thuật:**
- **Filter interface design:**
  ```go
  type Filter interface {
      OnRequest(ctx *RequestContext) FilterStatus  // CONTINUE | STOP
      OnResponse(ctx *RequestContext) FilterStatus
      Name() string
  }
  
  type FilterChain struct {
      filters []Filter
  }
  
  func (c *FilterChain) Execute(ctx *RequestContext) {
      for _, f := range c.filters {
          if f.OnRequest(ctx) == STOP {
              return  // short-circuit
          }
      }
      // forward to upstream
      // then reverse order for OnResponse
  }
  ```
- **Request Context (shared state across filters):**
  - Carry metadata between filters without tight coupling
  - `context.Context` with typed keys (avoid string keys)
  - Mutable headers, route info, metrics tags
- **Filter ordering:** Configured via YAML, executed in order
- **Hot-reload filters:** Config change → rebuild filter chain → atomic swap
  - `atomic.Value` cho filter chain pointer (giống Dự Án 5 - Rate Limiter COW pattern)
- **Retry filter complexity:**
  - Retry must re-execute filters after it (route, LB) but not before (rate limit)
  - Partial chain re-execution
  - Retry budget: max N% of requests can be retries (prevent retry storm)
- **Circuit breaker state machine:**
  ```
  CLOSED ──(error rate > threshold)──▶ OPEN
  OPEN ──(timeout expires)──▶ HALF_OPEN
  HALF_OPEN ──(probe succeeds)──▶ CLOSED
  HALF_OPEN ──(probe fails)──▶ OPEN
  ```
  - Error tracking: sliding window counter (tái sử dụng từ Dự Án 5)
  - Per-upstream circuit breaker instances

**Kỹ năng Go cần dùng:** Interface design, middleware/chain-of-responsibility pattern, `atomic.Value`, `context.Context` with values, state machine pattern, `sync.RWMutex` cho shared state, decorator pattern

---

## 6. Milestones

### Milestone 1: L4 TCP Proxy + Connection Pool (Tuần 1-2)

- TCP listener: accept connections, goroutine-per-connection
- L4 proxy: bidirectional io.Copy with pooled buffers
- Connection pool: Get/Put/Discard lifecycle
- Static upstream configuration (YAML)
- Half-close handling
- **Benchmark:** Throughput (MB/s), added latency, connections/second
- **Compare:** vs direct connection (measure proxy overhead)

### Milestone 2: L7 HTTP Proxy + Filter Chain (Tuần 3-5)

- HTTP parser: parse request, forward to upstream, return response
- Filter chain engine: composable filter pipeline
- Rate limit filter: per-route token bucket
- Circuit breaker filter: error tracking, state machine
- Retry filter: configurable retry policy
- Router + Load Balancer: Round Robin, Weighted, Least Connections
- **Test:** Simulate upstream failures, verify circuit breaker behavior

### Milestone 3: Service Discovery + mTLS (Tuần 6-7)

- Consul integration: watch service endpoints, dynamic upstream updates
- Hot config reload: file watcher or gRPC xDS
- mTLS: `crypto/tls` mutual authentication
- Certificate rotation: watch cert files, reload without restart
- Health checking: active HTTP/TCP probes, endpoint status tracking
- **Test:** Add/remove upstream instances, verify zero-downtime routing

### Milestone 4: Observability + Production (Tuần 8-9)

- Prometheus metrics: request_total, request_duration, active_connections
- OpenTelemetry: inject trace context headers, create proxy spans
- Access logging: structured JSON (method, path, status, duration, upstream)
- Admin API: /config, /stats, /clusters, /pprof
- Graceful shutdown: drain connections, complete in-flight requests
- **Deliverable:** Deploy sidecar alongside 3 services, demo traffic management

---

## 7. Điểm Nổi Bật Cho Portfolio

- **Networking depth**: TCP proxying, connection pooling, TLS — lowest level of application stack
- **Design patterns**: Filter chain, connection pool, circuit breaker, state machine
- **Infrastructure expertise**: Understanding how service mesh works internally
- **Production patterns**: Graceful shutdown, hot-reload, health checking

---

> **Ghi chú:** Service mesh knowledge cực kỳ valued ở các công ty có microservices architecture lớn: Shopee (Istio/Envoy), Grab (custom service mesh), VNG (internal mesh). Building your own proxy shows deep infrastructure understanding.
