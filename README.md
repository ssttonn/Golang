# 🚀 Golang Expert Portfolio — System Design Documents

## Mục Tiêu

Portfolio gồm **12 dự án Production-grade** được thiết kế để nâng trình từ Senior → Expert/Staff Engineer, tập trung vào **High-Performance**, **Concurrency**, và **Distributed Systems**.

---

## 📋 Tổng Quan 12 Dự Án

| # | Dự Án | Domain | Thời Gian | Focus Chính |
|---|---|---|---|---|
| 01 | [Real-time Bidding Engine](./01-realtime-bidding-engine/) | AdTech | 8 tuần | Ultra-low latency, zero-alloc, GC tuning |
| 02 | [Distributed Task Scheduler](./02-distributed-task-scheduler/) | Infrastructure | 9 tuần | Timing Wheel, Leader Election, etcd |
| 03 | [Event-Driven Payment Gateway](./03-event-driven-payment-gateway/) | FinTech | 9 tuần | Saga Pattern, Event Sourcing, Idempotency |
| 04 | [Real-time Chat Platform](./04-realtime-chat-platform/) | Social/Comms | 10 tuần | WebSocket 500K conn, epoll, Fanout |
| 05 | [Multi-Tenant Rate Limiter](./05-multi-tenant-rate-limiter/) | Platform Infra | 8 tuần | Lock-free counters, Redis Lua, COW |
| 06 | [Flash Sale Engine](./06-flash-sale-engine/) | E-commerce | 8 tuần | Distributed locking, singleflight, fair queue |
| 07 | [Distributed Log Pipeline](./07-distributed-log-pipeline/) | Observability | 10 tuần | WAL, io.Reader pipeline, plugin system |
| 08 | [Real-time Game Server](./08-realtime-game-server/) | Gaming | 10 tuần | UDP, game loop 60Hz, spatial hashing, ECS |
| 09 | [IoT Telemetry Platform](./09-iot-telemetry-platform/) | IoT/Industrial | 10 tuần | MQTT broker, time-series, 1M devices |
| 10 | [In-Memory Cache Engine](./10-in-memory-cache-engine/) | Storage Engine | 10 tuần | RESP protocol, Skip List, AOF/RDB, Replication |
| 11 | [Sidecar Proxy / Service Mesh](./11-sidecar-proxy-service-mesh/) | Platform Infra | 9 tuần | TCP proxy, conn pool, filter chain, mTLS |
| 12 | [Distributed Search Engine](./12-distributed-search-engine/) | Search/IR | 12 tuần | Inverted index, BM25, mmap, scatter-gather |

---

## 🎯 Skill Coverage Matrix

| Kỹ Năng Go Nâng Cao | 01 | 02 | 03 | 04 | 05 | 06 | 07 | 08 | 09 | 10 | 11 | 12 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| `sync.Pool` / Object Pooling | ✅ | | | ✅ | ✅ | | ✅ | ✅ | | ✅ | ✅ | |
| `sync/atomic` / Lock-free | ✅ | | | | ✅ | ✅ | | | | | | |
| `context.Context` / Timeout | ✅ | ✅ | ✅ | | | ✅ | ✅ | | | | ✅ | ✅ |
| Goroutine Pool / Lifecycle | | ✅ | ✅ | ✅ | | | | | | | | |
| Channel Patterns | ✅ | ✅ | | ✅ | | ✅ | ✅ | | | ✅ | | |
| `pprof` / GC Tuning | ✅ | | | ✅ | ✅ | | | ✅ | | | | |
| gRPC / Protobuf | ✅ | ✅ | ✅ | | ✅ | | ✅ | | ✅ | | | ✅ |
| Kafka Producer/Consumer | ✅ | ✅ | ✅ | ✅ | | ✅ | | | ✅ | | | |
| Redis Advanced (Lua, Pub/Sub) | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | | | ✅ | | | |
| State Machine / Saga | | | ✅ | | | | | | | | ✅ | |
| Leader Election / Consensus | | ✅ | | | | | | | | | | ✅ |
| Custom Data Structures | | ✅ | | | ✅ | | | ✅ | | ✅ | | ✅ |
| WebSocket / TCP Networking | | | | ✅ | | | | | ✅ | ✅ | ✅ | |
| UDP Networking | | | | | | | | ✅ | | | | |
| Event Sourcing / CQRS | | | ✅ | | | | | | | | | |
| `syscall.Mmap` / Low-level I/O | | | | | | | ✅ | | | | | ✅ |
| WAL / Persistence | | | | | | | ✅ | | | ✅ | | ✅ |
| Protocol Implementation | | | | | | | | ✅ | ✅ | ✅ | | |
| Plugin / Pipeline Architecture | | | | | | | ✅ | | | | ✅ | |
| Spatial Algorithms | | | | | | | | ✅ | | | | |
| Compression / Encoding | | | | | | | | ✅ | | | | ✅ |

---

## 📐 Lộ Trình Thực Hiện Đề Xuất

### Track 1: "Production Backend" (Phổ biến nhất)
```
P05 Rate Limiter (8w) → P06 Flash Sale (8w) → P03 Payment Gateway (9w) → P04 Chat Platform (10w)
```
**Target:** Backend Engineer ở Shopee, VNPay, MoMo, ZaloPay

### Track 2: "Infrastructure / Platform"
```
P05 Rate Limiter (8w) → P02 Task Scheduler (9w) → P07 Log Pipeline (10w) → P11 Service Mesh (9w)
```
**Target:** Platform Engineer, SRE ở VNG, FPT, Grab

### Track 3: "Deep Systems" (Ấn tượng nhất)
```
P10 Cache Engine (10w) → P12 Search Engine (12w) → P01 RTB Engine (8w)
```
**Target:** Staff/Principal Engineer, đặc biệt ấn tượng trong System Design interviews

### Track 4: "Niche Specialist"
```
P08 Game Server (10w) → P09 IoT Platform (10w)
```
**Target:** Game backend, IoT — niche markets nhưng high-value

### Recommended "All-Rounder" (Pick 5):
```
P10 Cache Engine → P05 Rate Limiter → P03 Payment Gateway → P04 Chat Platform → P12 Search Engine
```

---

## 🛠️ Công Cụ Chung Cần Chuẩn Bị

| Công Cụ | Mục Đích |
|---|---|
| **Docker Compose** | Local dev environment cho Redis, Kafka, PostgreSQL, etcd |
| **k6 / vegeta / wrk** | Load testing |
| **pprof** | CPU/Memory profiling |
| **golangci-lint** | Code quality |
| **Prometheus + Grafana** | Monitoring stack |
| **Jaeger** | Distributed tracing |
| **TablePlus / DBeaver** | Database GUI |
| **RedisInsight** | Redis GUI |
| **Kafka UI (Conduktor)** | Kafka topic monitoring |
| **Wireshark** | Network protocol debugging (P08, P09, P10, P11) |

---

## 📝 Template cho Document Mỗi Dự Án

Khi hoàn thành mỗi dự án, tạo thêm các document sau:

```
project-name/
├── README.md              ← System Design Document (đã có)
├── ARCHITECTURE.md        ← Chi tiết kiến trúc + diagrams
├── DECISIONS.md           ← Architecture Decision Records (ADR)
├── BENCHMARKS.md          ← Performance benchmark results
├── LEARNINGS.md           ← Lessons learned, trade-offs
├── docker-compose.yml     ← Local infrastructure
└── src/                   ← Source code
```

---

## 📊 Thống Kê Portfolio

| Metric | Value |
|---|---|
| **Tổng số dự án** | 12 |
| **Tổng thời gian ước tính** | ~113 tuần (~2.2 năm nếu làm sequential) |
| **Domains bao phủ** | 9 (AdTech, Infra, FinTech, Social, E-commerce, Observability, Gaming, IoT, Search) |
| **Go advanced skills** | 22 kỹ năng nâng cao |
| **Unique Go challenges** | 36 bài toán khó |

---

> **Note:** Không cần làm hết 12 dự án. Chọn 4-5 dự án theo track phù hợp với career goal. Mỗi dự án đều được thiết kế để showcase trong technical interview. Focus vào: **(1)** Tại sao chọn design này, **(2)** Trade-offs đã cân nhắc, **(3)** Benchmark results chứng minh performance claims.
