# 🏗️ Dự Án 3: Event-Driven Payment Gateway — "GoPay"

## Domain: FinTech — Payment Processing

---

## 1. Bối Cảnh & Mô Tả

Xây dựng một **Payment Gateway** xử lý giao dịch thanh toán online, tương tự VNPay, MoMo Gateway, hoặc Stripe. Hệ thống phải:

- Xử lý **payment transactions** với tính consistency tuyệt đối (không mất tiền, không charge double)
- Tích hợp multiple **Payment Service Providers (PSPs)**: ngân hàng, ví điện tử, thẻ quốc tế
- Implement **Saga pattern** cho distributed transactions across services
- **Idempotency** tuyệt đối — retry bao nhiêu lần cũng chỉ charge 1 lần
- **Event Sourcing** — mọi thay đổi state đều là immutable event, audit trail 100%

Đây là domain mà **correctness > performance**, nhưng vẫn phải đảm bảo throughput cao.

---

## 2. Chỉ Số Chịu Tải (SLAs)

| Metric | Target |
|---|---|
| **Peak TPS** | 20,000 transactions/second |
| **p99 Latency** | ≤ 500ms (end-to-end payment flow) |
| **Availability** | 99.99% (52 phút downtime/năm) |
| **Data Consistency** | **Exactly-once** payment processing |
| **Idempotency Window** | 24 giờ (replay cùng idempotency key → same result) |
| **Event Store Size** | ~100M events/ngày, retention 7 năm |
| **Reconciliation** | T+1 reconciliation accuracy 99.999% |
| **Fraud Detection** | Real-time, ≤ 50ms per transaction |

---

## 3. Tech Stack

| Layer | Technology | Lý Do |
|---|---|---|
| **Language** | Go 1.23+ | Strong typing, fast compilation, goroutine cho async PSP calls |
| **API Protocol** | gRPC (internal) + REST/GraphQL (merchant-facing) | gRPC cho inter-service; REST cho merchant integration |
| **Primary Database** | CockroachDB (hoặc TiDB) | Distributed SQL, SERIALIZABLE isolation, auto-sharding |
| **Event Store** | Apache Kafka (Event Sourcing) + PostgreSQL (snapshot) | Kafka làm immutable event log; PG cho materialized state |
| **Cache** | Redis Cluster 7.x | Idempotency key store, rate limiting, session cache |
| **Saga Orchestrator** | Custom Go implementation (hoặc Temporal) | Orchestrate multi-step payment flow |
| **Fraud Engine** | Redis + Go rule engine (in-process) | Real-time fraud scoring |
| **Secret Management** | HashiCorp Vault | PCI-DSS compliance, encrypt sensitive data |
| **API Gateway** | Kong / Envoy | Rate limiting, authentication, request routing |
| **Monitoring** | Prometheus + Grafana + ELK Stack + Jaeger | Full observability stack |
| **CI/CD** | GitLab CI + ArgoCD + Kubernetes | GitOps deployment |

---

## 4. Kiến Trúc Hệ Thống

### 4.1 High-Level Architecture

```
┌──────────┐  ┌──────────┐  ┌──────────┐
│ Merchant │  │ Merchant │  │  Mobile  │
│   App    │  │   Web    │  │   App    │
└────┬─────┘  └────┬─────┘  └────┬─────┘
     │             │             │
     └─────────────┼─────────────┘
                   │
          ┌────────▼────────┐
          │   API Gateway   │──── Rate Limit + Auth + WAF
          │   (Kong/Envoy)  │
          └────────┬────────┘
                   │
     ┌─────────────┼──────────────┐
     │             │              │
┌────▼────┐  ┌─────▼─────┐  ┌────▼─────┐
│ Payment │  │  Payment  │  │ Payment  │
│ API     │  │  API      │  │ API      │
│ Node 1  │  │  Node 2   │  │ Node 3   │
└────┬────┘  └─────┬─────┘  └────┬─────┘
     │             │              │
     └─────────────┼──────────────┘
                   │
    ┌──────────────┼──────────────────────────┐
    │              │                          │
┌───▼────┐  ┌─────▼──────┐  ┌────────────┐  │
│ Saga   │  │  Fraud     │  │ Idempotency│  │
│Orchestr│  │  Detection │  │  Service   │  │
│  ator  │  │  Engine    │  │            │  │
└───┬────┘  └────────────┘  └────────────┘  │
    │                                        │
    │  ┌──────────────────────────────────┐  │
    │  │         Event Bus (Kafka)        │  │
    │  └──┬────────┬────────┬────────┬───┘  │
    │     │        │        │        │      │
    │  ┌──▼──┐  ┌──▼──┐  ┌─▼───┐  ┌▼────┐ │
    │  │Wallet│  │Bank │  │Card │  │Notif│ │
    │  │Svc   │  │Svc  │  │Svc  │  │Svc  │ │
    │  └──┬───┘  └──┬──┘  └──┬──┘  └─────┘ │
    │     │         │        │              │
    │  ┌──▼──┐  ┌───▼──┐  ┌─▼────┐         │
    │  │MoMo │  │VCB   │  │Visa/ │         │
    │  │ZPay │  │TCB   │  │Master│         │
    │  │API  │  │API   │  │API   │         │
    │  └─────┘  └──────┘  └──────┘         │
    │                                       │
    └───────────────────────────────────────┘

    Storage Layer:
    ┌────────────┐  ┌─────────┐  ┌──────┐  ┌───────┐
    │CockroachDB │  │  Kafka  │  │Redis │  │ Vault │
    │(State/Snap)│  │(Events) │  │(Cache)│  │(Secrets│
    └────────────┘  └─────────┘  └──────┘  └───────┘
```

### 4.2 Data Flow — Payment Transaction

```
=== Happy Path: Payment Creation ===

1. [Merchant] ──POST /v1/payments──▶ [API Gateway]
   Headers: X-Idempotency-Key: "uuid-abc-123"

2. [API Gateway] ──▶ [Payment API Service]

3. [Payment API] xử lý:
   a. Check Idempotency:
      Redis GET idempotency:{key} 
      → Nếu exists: return cached response (200 OK, same result)
      → Nếu not exists: proceed
   
   b. Fraud Check (sync, ≤50ms):
      gRPC call → Fraud Engine
      → Evaluate rules: velocity check, amount threshold, device fingerprint
      → PASS / BLOCK / REVIEW

   c. Nếu PASS: Publish event "PaymentInitiated" → Kafka

4. [Saga Orchestrator] consume "PaymentInitiated":
   
   Saga Steps (orchestration pattern):
   ┌─────────────────────────────────────────────────┐
   │ Step 1: Reserve Balance                         │
   │   → Wallet Service: HOLD $100 from merchant     │
   │   → Compensate: RELEASE $100                    │
   ├─────────────────────────────────────────────────┤
   │ Step 2: Process with PSP                        │
   │   → Bank Service: Call VCB API to charge user   │
   │   → Compensate: Call VCB API to refund          │
   ├─────────────────────────────────────────────────┤
   │ Step 3: Settle to Merchant                      │
   │   → Wallet Service: CREDIT merchant account     │
   │   → Compensate: DEBIT merchant account          │
   ├─────────────────────────────────────────────────┤
   │ Step 4: Notify                                  │
   │   → Notification Service: webhook + push        │
   └─────────────────────────────────────────────────┘

5. Mỗi step publish event to Kafka:
   "BalanceReserved" → "PSPCharged" → "MerchantSettled" → "PaymentCompleted"

6. [Payment API] update materialized state:
   CockroachDB: UPDATE payment SET status='COMPLETED'
   Redis: SET idempotency:{key} = response (TTL 24h)

7. Return response to Merchant

=== Compensation Flow (khi Step 2 fail) ===
1. Bank Service fail (VCB timeout)
2. Saga Orchestrator trigger compensation:
   → Step 1 compensate: RELEASE $100 from hold
3. Publish "PaymentFailed" event
4. Update state: status='FAILED', reason='PSP_TIMEOUT'
```

### 4.3 Microservices Breakdown

| Service | Responsibility |
|---|---|
| **Payment API** | REST/gRPC endpoint, request validation, idempotency check |
| **Saga Orchestrator** | Coordinate multi-step payment flow, manage compensations |
| **Wallet Service** | Internal ledger, balance management, hold/release/credit/debit |
| **Bank Connector** | Adapter pattern cho mỗi bank API (VCB, TCB, BIDV...) |
| **Card Connector** | Visa/Mastercard payment processing, 3D Secure |
| **E-Wallet Connector** | MoMo, ZaloPay, ViettelPay integration |
| **Fraud Detection** | Real-time rule engine, ML scoring, velocity checks |
| **Notification Service** | Webhook delivery, push notification, SMS |
| **Reconciliation Service** | T+1 batch job: compare internal records vs PSP records |
| **Reporting Service** | OLAP queries, merchant settlement reports |

---

## 5. Core Golang Challenges

### Challenge 1: Saga Orchestrator — State Machine với Crash Recovery

**Vấn đề:** Payment saga có 4 steps. Nếu service crash giữa step 2 và step 3, hệ thống phải recover và tiếp tục từ đúng chỗ đó — **không charge double, không mất tiền**. Đây là bài toán distributed transaction khó nhất.

**Yêu cầu kỹ thuật:**
- Implement **Saga state machine** với states: STARTED → STEP_N_PENDING → STEP_N_COMPLETED → ... → SAGA_COMPLETED / COMPENSATING → COMPENSATED
- **Persist saga state** vào CockroachDB trước mỗi step transition (write-ahead)
- On crash recovery:
  - Load all INCOMPLETE sagas from DB
  - Resume từ last persisted state
  - Idempotent step execution (mỗi step có unique execution ID)
- Implement **compensation logic**: reverse execution order, mỗi step có compensating action
- **Concurrent saga execution:** Mỗi saga chạy trong 1 goroutine, cần manage 20K concurrent sagas

**Kỹ năng Go cần dùng:** State machine pattern, `context.Context` propagation across saga steps, `errgroup` cho parallel compensation, database transaction management, interface design cho step abstraction

---

### Challenge 2: Event Sourcing + CQRS — Immutable Event Log với Eventual Consistency

**Vấn đề:** Mọi thay đổi state phải được ghi dưới dạng immutable event vào Kafka. Materialized view (read model) trong CockroachDB phải eventually consistent với event log. Nếu consumer lag hoặc crash, read model phải tự heal.

**Yêu cầu kỹ thuật:**
- **Event Store design:**
  - Kafka topic per aggregate type (payment-events, wallet-events)
  - Event schema: `{event_id, aggregate_id, event_type, payload, timestamp, version}`
  - Optimistic concurrency: version check trước khi append event
- **Projection (Consumer):**
  - Kafka consumer group: consume events, update CockroachDB materialized view
  - **Exactly-once consumer:** Kafka offset + DB update trong cùng transaction (transactional outbox pattern)
  - Handle out-of-order events: version-based ordering
  - Rebuild projection từ đầu (replay all events) khi schema change
- **Snapshot pattern:** Sau mỗi 100 events, save snapshot để tránh replay toàn bộ history
- **Concurrency issue:** Nhiều events cho cùng aggregate (payment_id) phải được process sequentially

**Kỹ năng Go cần dùng:** Kafka consumer group management, database transaction isolation levels, `sync.Mutex` per-aggregate locking, channel-based event processing pipeline, interface design cho event handler registry

---

### Challenge 3: Idempotency Layer — Distributed Deduplication ở Scale

**Vấn đề:** Merchant có thể retry request do network timeout. Hệ thống phải đảm bảo cùng một idempotency key chỉ tạo ra đúng 1 payment. Nhưng có race condition: 2 requests cùng key đến cùng lúc trên 2 server khác nhau.

**Yêu cầu kỹ thuật:**
- **Redis-based idempotency:**
  - `SET idempotency:{key} {request_hash} NX EX 86400` (NX = only if not exists)
  - Nếu SET thành công → process request
  - Nếu SET fail → request đang được process bởi server khác → **wait hoặc return cached result**
- **Race condition handling:**
  - Request A arrives server 1, SET NX succeeds, starts processing
  - Request B arrives server 2, SET NX fails
  - Request B phải wait cho Request A complete → polling Redis cho result
  - Implement **spin-wait with exponential backoff** (nhưng dùng Go channel thay vì busy-wait)
- **Three states:** IN_PROGRESS, COMPLETED (with response), FAILED
- **Edge case:** Request A crash giữa chừng → idempotency key stuck ở IN_PROGRESS → TTL-based cleanup + retry allowance

**Kỹ năng Go cần dùng:** Redis Lua scripting (atomic check-and-set), `context.WithTimeout` cho wait logic, `time.NewTicker` cho polling, error handling patterns, `sync.Once` cho initialization

---

## 6. Milestones

### Milestone 1: Payment API + Idempotency Layer (Tuần 1-2)

- Setup project: Clean Architecture, domain model design
- gRPC + REST API: CreatePayment, GetPayment, ListPayments
- Idempotency middleware: Redis NX-based deduplication
- CockroachDB schema: payments, events, idempotency_keys tables
- **Test:** Concurrent requests cùng idempotency key → verify exactly-once

### Milestone 2: Event Sourcing + Saga Foundation (Tuần 3-5)

- Kafka producer: publish domain events (PaymentInitiated, PaymentCompleted, etc.)
- Event store: append-only event log per payment aggregate
- Kafka consumer: build materialized view in CockroachDB
- Saga state machine: define steps, transitions, compensation logic
- Persist saga state to DB, implement crash recovery
- **Test:** Kill saga mid-execution, restart, verify resume correctly

### Milestone 3: PSP Integration + Fraud Detection (Tuần 6-7)

- Adapter pattern: implement Bank connector interface
- Mock PSP: simulate VCB/TCB API with configurable latency/failure
- Fraud rule engine: velocity check, amount threshold, blacklist
- Circuit breaker cho PSP calls (gobreaker)
- **Test:** PSP failure → saga compensation → refund → verify consistency

### Milestone 4: Reconciliation + Observability (Tuần 8-9)

- T+1 reconciliation job: compare internal events vs PSP settlement file
- Discrepancy detection + alert
- Prometheus metrics: TPS, success rate, latency per PSP, saga duration
- Distributed tracing: trace payment từ API → Saga → PSP → Settlement
- **Deliverable:** End-to-end demo: create payment → process → settle → reconcile

---

## 7. Điểm Nổi Bật Cho Portfolio

- **Financial correctness:** Chứng minh khả năng xử lý tiền chính xác 100%
- **Saga pattern:** Production-level implementation, không phải toy example
- **Event Sourcing:** Full audit trail, event replay capability
- **Domain expertise:** FinTech — domain có giá trị cao nhất trong ngành

---

> **Ghi chú:** Dự án này map trực tiếp với VNPay, MoMo, ZaloPay, VNPT Pay, ShopeePay — các công ty FinTech lớn nhất Việt Nam. Kiến trúc Saga + Event Sourcing là pattern chuẩn trong payment processing.
