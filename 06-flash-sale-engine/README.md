# 🏗️ Dự Án 6: Flash Sale & Inventory Engine — "GoFlash"

## Domain: E-commerce — Inventory Management & Flash Sale

---

## 1. Bối Cảnh & Mô Tả

Xây dựng một **Flash Sale Engine** — hệ thống xử lý sự kiện bán hàng giới hạn (flash sale, deal sốc) nơi hàng nghìn người dùng tranh mua cùng một sản phẩm trong cùng một thời điểm. Đây là bài toán kinh điển của e-commerce:

- **10,000 concurrent users** cùng bấm "Mua ngay" cho **100 sản phẩm** trong vòng 1 giây
- **Không oversell** — bán 101 sản phẩm khi chỉ có 100 tồn kho = thảm họa
- **Không undersell** — nếu lock quá chặt, throughput giảm, user bị timeout, mất doanh thu
- **Công bằng** — user bấm trước phải mua được trước (FIFO fairness)
- **Chống bot** — rate limit + device fingerprint + CAPTCHA integration

Đây là bài toán mà **mọi e-commerce engineer ở Việt Nam đều phải giải**, nhưng giải sạch ở scale lớn đòi hỏi deep understanding về distributed locking, optimistic concurrency, và queue-based throttling.

---

## 2. Chỉ Số Chịu Tải (SLAs)

| Metric | Target |
|---|---|
| **Peak Concurrent Users** | 100,000 users trên 1 flash sale event |
| **Order Creation RPS** | 50,000 requests/second (peak, mỗi user bấm nhiều lần) |
| **Actual Order TPS** | 10,000 successful orders/second |
| **p99 Latency** | ≤ 200ms (từ click "Mua" đến nhận kết quả) |
| **Inventory Accuracy** | 100% — zero oversell |
| **Availability** | 99.95% trong flash sale window |
| **Flash Sale Duration** | 30 phút — 2 giờ |
| **SKU Count per Event** | 1,000 — | **API Framework (Public)** | Fiber (Go 1.23+) | High-performance, low-allocation REST endpoints built on `fasthttp` |
| **API Protocol (Internal)**| gRPC | Inter-service communication |
| **Primary Database** | PostgreSQL 16 + pgx | SERIALIZABLE isolation cho inventory consistency |
| **Inventory Cache** | Redis Cluster 7.x | In-memory stock counter, Lua script cho atomic decrement |
| **Order Queue** | Apache Kafka 3.x | Decouple order creation từ payment processing |
| **Rate Limiting** | Redis + In-process Token Bucket | Chống bot, throttle requests per user |
| **Session/Token** | Redis | JWT blacklist, device fingerprint store |
| **CDN** | Cloudflare / Akamai | Static assets + sale page caching |
| **Anti-Bot** | reCAPTCHA v3 + custom rule engine | Device fingerprint, behavioral analysis |
| **Monitoring** | Prometheus + Grafana + PagerDuty | Real-time alert khi oversell/error spike |
| **Load Testing** | k6 + Grafana k6 Cloud | Simulate flash sale traffic pattern |
| **Feature Flag** | Unleash (hoặc LaunchDarkly) | Toggle flash sale on/off, gradual rollout |

---

## 4. Kiến Trúc Hệ Thống

### 4.1 High-Level Architecture

```
┌──────────┐  ┌──────────┐  ┌──────────┐
│  Mobile  │  │   Web    │  │   Bot    │
│   App    │  │  Client  │  │ (blocked)│
└────┬─────┘  └────┬─────┘  └────┬─────┘
     │             │              │
     └─────────────┼──────────────┘
                   │
          ┌────────▼────────┐
          │       CDN       │──── Cache sale page HTML/assets
          └────────┬────────┘
                   │
          ┌────────▼────────┐
          │  API Gateway    │──── Rate Limit (per user/IP)
          │  (Kong/Envoy)   │──── Anti-Bot Check
          └────────┬────────┘
                   │
     ┌─────────────┼──────────────┐
     │             │              │
┌────▼─────┐ ┌────▼─────┐  ┌────▼─────┐
│ Sale API │ │ Sale API │  │ Sale API │
│  Node 1  │ │  Node 2  │  │  Node 3  │
│ (Fiber)  │ │ (Fiber)  │  │ (Fiber)  │
└────┬─────┘ └────┬─────┘  └────┬─────┘
     │            │              │
     └────────────┼──────────────┘
                  │
    ┌─────────────┼─────────────────────────┐
    │             │                         │
┌───▼────┐  ┌────▼─────┐  ┌────────────┐   │
│ Redis  │  │ Inventory│  │   Order    │   │
│Cluster │  │ Service  │  │  Service   │   │
│(Stock) │  │ (gRPC)   │  │  (gRPC)    │   │
└────────┘  └────┬─────┘  └─────┬──────┘   │
                 │              │           │
            ┌────▼─────┐  ┌────▼─────┐     │
            │PostgreSQL│  │  Kafka   │     │
            │(Inventory│  │(Order Q) │     │
            │  + Order)│  └────┬─────┘     │
            └──────────┘       │           │
                          ┌────▼─────┐     │
                          │ Payment  │     │
                          │ Service  │     │
                          └──────────┘     │
                                           │
    ┌──────────────────────────────────────┘
    │
┌───▼──────────┐  ┌──────────────┐
│ Notification │  │  Analytics   │
│   Service    │  │  Service     │
└──────────────┘  └──────────────┘
```

### 4.2 Data Flow — Flash Sale Purchase

```
=== Pre-Sale Warm-up (T - 10 phút) ===

1. [Admin] tạo Flash Sale Event:
   - Danh sách SKUs + số lượng tồn kho
   - Thời gian bắt đầu/kết thúc
   - Rate limit config (max 5 requests/user/phút)

2. [Inventory Service] warm cache:
   - Load stock từ PostgreSQL → Redis
   - Redis key: stock:{sku_id} = quantity
   - SET sale_status:{event_id} = "WARMING"

3. [CDN] cache sale page, product images

=== Flash Sale — Critical Path ===

1. [Client] ──POST /v1/flash-sale/{event_id}/purchase──▶ [API Gateway]
   Body: {sku_id, quantity: 1, user_id, device_fingerprint}

2. [API Gateway]:
   a. Rate Limit: Token Bucket per user_id (5 req/min)
   b. Anti-Bot: Validate reCAPTCHA token + device fingerprint
   c. Forward to Sale API (least-connections balancing)

3. [Sale API] (Fiber App) xử lý (target: ≤ 50ms):
   
   a. ── Validation (≤ 5ms) ──
      - Sale event active? (in-memory cache, refresh mỗi 1s)
      - User đã mua SKU này chưa? (Redis SET: purchased:{event_id}:{user_id})
      - Quantity ≤ max_per_user?
   
   b. ── Stock Reservation (≤ 10ms) ──
      Redis Lua Script (ATOMIC):
      ```
      local stock = redis.call('GET', 'stock:' .. sku_id)
      if tonumber(stock) >= quantity then
          redis.call('DECRBY', 'stock:' .. sku_id, quantity)
          return 1  -- SUCCESS
      else
          return 0  -- OUT OF STOCK
      end
      ```
      → Nếu return 0: HTTP 409 "Sold Out" → Client
      → Nếu return 1: proceed
   
   c. ── Order Creation (≤ 20ms) ──
      Kafka Produce: topic "orders", partition = hash(user_id)
      Message: {order_id, user_id, sku_id, quantity, reserved_at, ttl: 15min}
      
      Redis: SET order_hold:{order_id} = {details} EX 900 (15 min TTL)
      
   d. ── Response ──
      HTTP 201: {order_id, payment_deadline: now + 15min, amount: $X}

4. [Order Consumer] consume from Kafka:
   a. INSERT order vào PostgreSQL (state: RESERVED)
   b. Trigger [Payment Service]: create payment intent
   c. Trigger [Notification]: push notification "Bạn có 15 phút để thanh toán"

5. [Payment Flow]:
   a. User thanh toán trong 15 phút → Order state: COMPLETED
   b. User không thanh toán → TTL expire:
      - [Stock Release Worker] detect expired order_hold
      - Redis: INCRBY stock:{sku_id} {quantity} (return stock)
      - PostgreSQL: UPDATE order SET state = CANCELLED

=== Anti-Oversell Safety Net ===

Mỗi 5 giây, [Reconciliation Worker]:
1. Sum(reserved + completed orders) per SKU
2. Compare vs original stock
3. Nếu sum > original → ALERT + block further sales for SKU
4. Nếu Redis stock < 0 (should never happen) → CRITICAL ALERT
```

### 4.3 Microservices Breakdown

| Service | Responsibility |
|---|---|
| **Sale API** | Public REST endpoints (Fiber), validation, stock reservation via Redis |
| **Inventory Service** | Stock management, cache warming, stock reconciliation |
| **Order Service** | Order CRUD, state machine (RESERVED → PAID → COMPLETED → CANCELLED) |
| **Payment Service** | Payment processing, timeout management |
| **Notification Service** | Push notification, SMS, email cho order status |
| **Anti-Bot Service** | Device fingerprint, CAPTCHA verification, behavioral analysis |
| **Analytics Service** | Real-time dashboard: conversion rate, stock depletion curve |
| **Admin Service** | Flash sale CRUD, stock management UI |

---

## 5. Core Golang Challenges

### Challenge 1: Distributed Stock Counter — Zero Oversell với Maximum Throughput

**Vấn đề:** 50K requests/second cùng mua 1 SKU có 100 units. Nếu dùng PostgreSQL `SELECT FOR UPDATE` → max ~5K TPS do row lock contention. Nếu dùng Redis naively → race condition giữa GET và DECRBY. Phải đảm bảo **zero oversell** mà vẫn handle 50K RPS.

**Yêu cầu kỹ thuật:**
- **Redis Lua Script** cho atomic check-and-decrement (như data flow ở trên)
- **Local pre-filtering:** Mỗi Sale API instance giữ local approximate stock count
  - Nếu local count ≤ 0 → reject ngay (không gọi Redis) → giảm 90% Redis load
  - Periodic sync local count từ Redis mỗi 500ms
- **Singleflight pattern** (`golang.org/x/sync/singleflight`):
  - Nhiều goroutines cùng query stock cho cùng SKU → chỉ 1 Redis call, share result
  - Giảm Redis fan-out khi "Xem tồn kho" spike
- **Hot key mitigation:**
  - SKU cực hot (ví dụ: iPhone giá 1đ) → single Redis key bị bottleneck
  - Solution: Shard stock across N Redis keys (`stock:{sku_id}:shard_{0..N}`)
  - Allocate stock per shard (100 units / 10 shards = 10 units/shard)
  - Random shard selection per request → distribute load

**Kỹ năng Go cần dùng:** `singleflight.Group`, Redis Lua scripting via `go-redis`, `sync/atomic` cho local counter, `math/rand` cho shard selection, channel-based rate limiting

---

### Challenge 2: Order Timeout & Stock Release — Reliable Delayed Task Processing

**Vấn đề:** User reserve sản phẩm nhưng không thanh toán trong 15 phút. Stock phải được release chính xác sau 15 phút — **không sớm (user mất đơn), không muộn (stock bị hold quá lâu)**. Nhưng server có thể crash, Redis có thể restart, Kafka consumer có thể lag.

**Yêu cầu kỹ thuật:**
- **Redis Key Expiration + Keyspace Notification:**
  - `SET order_hold:{order_id} EX 900`
  - Subscribe `__keyevent@0__:expired` → trigger stock release
  - **Vấn đề:** Redis keyspace notification là **best-effort, không guaranteed delivery**
  - **Giải pháp backup:** Scheduled scanner mỗi 30s: query PostgreSQL cho orders WHERE state=RESERVED AND reserved_at < now()-15min
- **Delayed Message Queue alternative:**
  - Kafka không support native delayed message
  - Solution 1: Redis Sorted Set (score = expire_time) + polling worker
  - Solution 2: Timing Wheel (tái sử dụng pattern từ Dự Án 2)
- **Idempotent stock release:**
  - Release cùng order 2 lần (do retry) → chỉ INCRBY stock 1 lần
  - Redis Lua: check order state trước khi INCRBY
  - PostgreSQL: UPDATE ... WHERE state = 'RESERVED' RETURNING id (atomic state transition)
- **Race condition:** User thanh toán **đúng lúc** order bị expire
  - Optimistic locking: version field trên order row
  - Nếu payment callback arrive sau expire → check version → nếu đã CANCELLED → refund

**Kỹ năng Go cần dùng:** Redis Pub/Sub (`__keyevent`), `time.AfterFunc` cho local timers, `context.WithDeadline`, database optimistic locking, `sync.Once` cho idempotent operations, error handling patterns

---

### Challenge 3: Request Throttling & Fair Queuing — Chống Bot + Đảm Bảo Công Bằng

**Vấn đề:** Bot có thể gửi 1000 requests/giây trong khi user thật chỉ bấm 1-2 lần. Phải throttle bots mà không ảnh hưởng user thật. Đồng thời đảm bảo FIFO fairness — user bấm trước phải được ưu tiên.

**Yêu cầu kỹ thuật:**
- **Multi-layer rate limiting:**
  ```
  Layer 1: IP-based (API Gateway) — 100 req/min per IP
  Layer 2: User-based (Sale API) — 5 req/min per user per SKU
  Layer 3: Global (Sale API) — 50K req/s total (circuit breaker)
  ```
- **Fair Queue implementation:**
  - Khi stock thấp (< 10% remaining): switch sang queue mode
  - Requests vào bounded queue (channel buffer)
  - FIFO processing: dequeue → reserve stock → respond
  - Queue full → HTTP 503 "Try again later"
- **Device Fingerprint + Behavioral Analysis:**
  - Track request pattern per user: interval, headers consistency
  - Score-based: score > threshold → CAPTCHA challenge
  - Implement in-process rule engine (không gọi external service — too slow)
- **Graceful degradation under load:**
  - Circuit breaker: nếu Redis latency > 10ms → reject non-premium users
  - Priority queue: premium/VIP users bypass regular queue
  - `GOMAXPROCS` tuning cho CPU-bound scoring logic

**Kỹ năng Go cần dùng:** `golang.org/x/time/rate` (Token Bucket), buffered channels cho fair queue, `container/heap` cho priority queue, middleware pattern, `http.Handler` wrapping, struct embedding cho rule engine

---

### Challenge 4: Fiber Context Safety & High-Throughput Performance Tuning

**Vấn đề:** Để đạt hiệu năng cực cao và zero allocation, Fiber tái sử dụng struct `fiber.Ctx` cho các request khác nhau (context pooling). Nếu chuyển context (`ctx`) này trực tiếp vào các background goroutine để ghi log hoặc push sang Kafka bất đồng bộ sau khi client nhận phản hồi → sẽ gây data race/corruption nghiêm trọng khi `ctx` được reset lại cho request khác. Đồng thời, cấu hình Fiber phải được tối ưu cho multi-core CPU.

**Yêu cầu kỹ thuật:**
- **Thread-safe background tasks:**
  - Sử dụng **`ctx.Copy()`** để nhân bản context trước khi truyền nó sang bất kỳ goroutine bất đồng bộ nào.
  - Phân tích ranh giới của lifecycle context: đảm bảo các biến trích xuất từ header hoặc body được copy sâu (deep-copied) sang struct độc lập trước khi gửi đi.
- **Tuning Fiber Engine:**
  - Cấu hình `Prefork: true` trong `fiber.Config` để bật tính năng OS-level load balancing (dùng socket `SO_REUSEPORT` cho phép chạy nhiều CPU process listen chung một port).
  - Điều chỉnh `ReadBufferSize` và `WriteBufferSize` tối ưu (e.g., 8KB) để tránh overload RAM khi duy trì 100K active connections.
  - Implement zero-allocation Custom Middlewares cho việc đếm Prometheus metrics thay vì sử dụng các thư viện phản chiếu (reflection) chậm chạp.

**Kỹ năng Go cần dùng:** `SO_REUSEPORT` configuration, `ctx.Copy()`, Fiber memory safety rules, concurrent memory safety, Go memory profiler (`pprof` check allocation).

---

## 6. Milestones

### Milestone 1: Inventory Service + Redis Stock Counter (Tuần 1-2)

- Setup project: domain model (SKU, Stock, FlashSaleEvent)
- PostgreSQL schema: inventory, flash_sale_events tables
- Redis Lua script: atomic stock check-and-decrement
- Cache warming: load stock from PG → Redis on sale start
- Unit test: concurrent stock reservation, verify zero oversell
- **Benchmark:** 50K concurrent goroutines reserving stock, verify accuracy

### Milestone 2: Sale API + Order Pipeline (Tuần 3-4)

- REST API: POST /purchase, GET /order/{id}
- Kafka producer: publish order events
- Order consumer: persist to PostgreSQL
- Order state machine: RESERVED → PAID → COMPLETED / CANCELLED
- Singleflight cho stock queries
- **Test:** Load test 50K RPS, verify p99 ≤ 200ms

### Milestone 3: Timeout & Stock Release (Tuần 5-6)

- Redis keyspace notification for order expiry
- Backup scanner: periodic PostgreSQL scan for expired orders
- Idempotent stock release (Lua script)
- Payment callback handling + race condition with expiry
- **Test:** Create 10K orders, let 50% expire, verify stock accurately returned

### Milestone 4: Anti-Bot + Fair Queuing + Observability (Tuần 7-8)

- Multi-layer rate limiting: IP, User, Global
- Fair queue mode (activate when stock < 10%)
- Device fingerprint scoring engine
- Prometheus metrics: conversion rate, stock curve, reject rate
- Grafana dashboard: real-time flash sale monitoring
- End-to-end load test: simulate real flash sale (100K users, 1K SKUs)
- **Deliverable:** Demo flash sale event with live dashboard

---

## 7. Điểm Nổi Bật Cho Portfolio

- **E-commerce domain expertise** — domain lớn nhất thị trường VN
- **Concurrency correctness** — zero oversell proof với benchmark
- **Queue theory** — fair queuing, priority, backpressure
- **Anti-abuse** — practical bot mitigation

---

> **Ghi chú:** Dự án này map trực tiếp với Shopee (flash sale), Tiki (deal sốc), Lazada (mega sale), Sendo, và Tiktok Shop. Flash sale engineering là core competency cho e-commerce engineer ở VN.
