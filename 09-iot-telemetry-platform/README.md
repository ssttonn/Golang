# 🏗️ Dự Án 9: IoT Telemetry Ingestion Platform — "GoTelemetry"

## Domain: IoT / Industrial — Device Telemetry & Monitoring

---

## 1. Bối Cảnh & Mô Tả

Xây dựng một **IoT Telemetry Platform** thu thập metrics từ hàng triệu thiết bị IoT (sensors, smart devices, industrial equipment). Hệ thống phải:

- **Ingest** telemetry data từ **1 triệu devices** đồng thời qua MQTT protocol
- **Process** data real-time: anomaly detection, threshold alerting
- **Store** time-series data hiệu quả cho query/visualization
- **Scale horizontally** khi số devices tăng
- **Protocol bridging**: MQTT → internal pipeline → multiple storage backends

Đây là bài toán **massive fan-in** (triệu devices → pipeline) kết hợp **time-series optimization** — domain đang bùng nổ ở Việt Nam với Smart City, Smart Factory.

---

## 2. Chỉ Số Chịu Tải (SLAs)

| Metric | Target |
|---|---|
| **Connected Devices** | 1,000,000 concurrent MQTT connections |
| **Messages/second** | 1,000,000 telemetry messages/second |
| **Message Size** | 100 — 500 bytes (typical sensor reading) |
| **Ingestion Throughput** | 500 MB/second |
| **p99 Ingestion Latency** | ≤ 100ms (device publish → stored in DB) |
| **Query Latency** | ≤ 200ms (single device, last 24h, 1-minute aggregates) |
| **Data Retention** | Hot: 30 ngày, Warm: 1 năm, Cold: 5 năm |
| **Alert Latency** | ≤ 5 giây từ anomaly → notification |
| **Availability** | 99.9% |
| **Data Compression Ratio** | ≥ 10:1 (time-series compression) |

---

## 3. Tech Stack

| Layer | Technology | Lý Do |
|---|---|---|
| **Language** | Go 1.23+ | High concurrency cho 1M connections, efficient binary parsing |
| **MQTT Broker** | Custom Go MQTT broker (hoặc EMQX + Go plugin) | Control over connection management, custom auth |
| **Message Queue** | Apache Kafka 3.x | Buffer between ingestion and processing, replay capability |
| **Time-Series DB** | TimescaleDB (PostgreSQL extension) | SQL interface, compression, continuous aggregates |
| **Hot Cache** | Redis Cluster 7.x | Latest values per device, dashboard queries |
| **Cold Storage** | MinIO (S3-compatible) + Parquet | Long-term archive, cost-effective |
| **Stream Processing** | Custom Go pipeline (hoặc Apache Flink cho complex CEP) | Real-time aggregation, anomaly detection |
| **Alert Engine** | Custom Go + Redis Streams | Threshold-based + trend-based alerting |
| **Device Registry** | PostgreSQL 16 | Device metadata, provisioning, authentication |
| **API** | gRPC (internal) + REST (dashboard/external) | gRPC cho throughput, REST cho ease of integration |
| **Dashboard** | Grafana | Time-series visualization, alerting UI |
| **Monitoring** | Prometheus + Grafana | Self-monitoring: throughput, lag, device count |
| **Deployment** | Kubernetes + Helm | Horizontal scaling based on device count |

---

## 4. Kiến Trúc Hệ Thống

### 4.1 High-Level Architecture

```
┌──────┐ ┌──────┐ ┌──────┐        ┌──────┐
│Sensor│ │Sensor│ │Sensor│  ....  │Sensor│   (1,000,000 devices)
│  1   │ │  2   │ │  3   │        │  N   │
└──┬───┘ └──┬───┘ └──┬───┘        └──┬───┘
   │ MQTT   │ MQTT   │ MQTT         │ MQTT
   └────────┼────────┼──────────────┘
            │        │
   ┌────────▼────────▼────────┐
   │    MQTT Broker Cluster    │
   │  ┌──────┐ ┌──────┐       │
   │  │Node 1│ │Node 2│ ...   │   (Connection-sharded)
   │  │(250K)│ │(250K)│       │
   │  └──┬───┘ └──┬───┘       │
   └─────┼────────┼───────────┘
         │        │
    ┌────▼────────▼────┐
    │   Kafka Cluster   │
    │  (Ingestion Bus)  │
    └────┬────────┬─────┘
         │        │
   ┌─────▼──┐  ┌──▼──────────┐
   │ Stream │  │   Batch     │
   │Process │  │  Processor  │
   │Pipeline│  │ (Hourly)    │
   └─┬──┬───┘  └──┬──────────┘
     │  │         │
┌────▼┐ │    ┌────▼──────┐
│Redis│ │    │  MinIO    │
│(Hot)│ │    │(Cold/S3)  │
└─────┘ │    └───────────┘
        │
   ┌────▼────────┐
   │ TimescaleDB  │
   │ (Time-Series)│
   └──────────────┘

   ┌──────────────┐   ┌───────────┐
   │ Alert Engine │   │  Grafana  │
   │ (Real-time)  │   │(Dashboard)│
   └──────────────┘   └───────────┘
```

### 4.2 Data Flow

```
=== Device Connection & Authentication ===

1. [IoT Device] ──MQTT CONNECT──▶ [MQTT Broker Node]
   ClientID: "device-{uuid}", Username: "device-{uuid}", Password: JWT token
   
2. [Broker] authenticate:
   a. Verify JWT signature (public key cached in-memory)
   b. Check device exists in registry (Redis cache → PostgreSQL fallback)
   c. Check device quota (max connections per tenant)
   d. CONNACK → Device

3. [Device] ──MQTT SUBSCRIBE──▶ topic: "devices/{device_id}/commands"
   (For receiving commands from cloud: firmware update, config change)

=== Telemetry Ingestion Flow ===

1. [Device] ──MQTT PUBLISH──▶ [Broker]
   Topic: "telemetry/{tenant_id}/{device_id}"
   Payload (Protobuf hoặc CBOR):
   {
     device_id: "temp-sensor-42",
     timestamp: 1705312800,
     metrics: [
       {name: "temperature", value: 25.6, unit: "celsius"},
       {name: "humidity", value: 65.2, unit: "percent"},
       {name: "battery", value: 87, unit: "percent"}
     ]
   }

2. [MQTT Broker]:
   a. Validate topic format + ACL (device chỉ publish vào topic của mình)
   b. Decode payload → validate schema
   c. Kafka Produce: topic "raw-telemetry", partition = hash(device_id)
      → Messages từ cùng device vào cùng partition → ordering!
   d. PUBACK → Device (QoS 1: at-least-once)

3. [Stream Processing Pipeline] consume from Kafka:
   
   a. ── Deduplication (≤ 1ms) ──
      Bloom filter: check {device_id + timestamp} uniqueness
      (MQTT QoS 1 có thể duplicate)
   
   b. ── Enrichment (≤ 2ms) ──
      Lookup device metadata từ Redis: {tenant, location, device_type}
      Add: {region: "hanoi", building: "A1", floor: 3}
   
   c. ── Anomaly Detection (≤ 5ms) ──
      Per-device sliding window (in-memory):
      - Mean + StdDev last 100 readings
      - Nếu |value - mean| > 3 * stddev → ANOMALY
      - Nếu value > threshold (configurable per device_type) → ALERT
   
   d. ── Fan-out writes (parallel) ──
      Goroutine 1: Redis SET latest:{device_id} = {metrics} (hot cache)
      Goroutine 2: TimescaleDB batch INSERT (1000 rows/batch)
      Goroutine 3: Nếu ANOMALY → Redis Stream → Alert Engine
      Goroutine 4: Kafka produce → "processed-telemetry" (cho downstream)

4. [Alert Engine]:
   a. Consume anomaly events từ Redis Stream
   b. Evaluate alert rules: severity, suppression (don't spam)
   c. Nếu fire: webhook → tenant's alert endpoint + push notification
   d. Update alert status in PostgreSQL

=== Query Flow (Dashboard) ===

1. [Grafana] ──SQL──▶ [TimescaleDB]
   SELECT time_bucket('1 minute', time) AS bucket,
          avg(temperature), max(temperature)
   FROM telemetry
   WHERE device_id = 'sensor-42' AND time > now() - interval '24 hours'
   GROUP BY bucket ORDER BY bucket

2. TimescaleDB serves từ:
   - Continuous Aggregate (pre-computed) cho common queries
   - Compressed chunks cho historical data (10:1 compression)
   
3. [Latest Value Query] ──▶ [Redis]:
   GET latest:sensor-42 → instant response (≤ 1ms)

=== Batch Processing (Hourly) ===

1. [Cron Job] mỗi giờ:
   a. Kafka consume: "processed-telemetry" → aggregate hourly stats
   b. Write aggregated data → Parquet files → MinIO (S3)
   c. TimescaleDB: drop_chunks older than 30 days (move to cold)
   d. Update continuous aggregates
```

### 4.3 Microservices / Components

| Component | Responsibility |
|---|---|
| **MQTT Broker** | Connection management, MQTT protocol, publish/subscribe |
| **Auth Service** | Device authentication, JWT verification, ACL |
| **Device Registry** | Device CRUD, metadata, provisioning |
| **Ingestion Pipeline** | Kafka consumer, dedup, enrichment, fan-out writes |
| **Anomaly Detector** | Per-device statistical analysis, threshold checking |
| **Alert Engine** | Alert rules, suppression, notification delivery |
| **Query API** | REST/gRPC for dashboard, device management |
| **Batch Processor** | Hourly aggregation, cold storage archival |
| **Command Service** | Cloud-to-device commands via MQTT |
| **OTA Service** | Firmware over-the-air update management |

---

## 5. Core Golang Challenges

### Challenge 1: Custom MQTT Broker — 1M Concurrent TCP Connections

**Vấn đề:** Off-the-shelf MQTT brokers (Mosquitto, EMQX) có limits hoặc overhead không kiểm soát được. Tự build MQTT broker bằng Go cho phép tối ưu connection handling, integrate trực tiếp với Kafka, và custom authentication.

**Yêu cầu kỹ thuật:**
- **MQTT v3.1.1/v5.0 protocol implementation:**
  - CONNECT, CONNACK, PUBLISH, PUBACK, SUBSCRIBE, SUBACK, PINGREQ, PINGRESP, DISCONNECT
  - QoS 0 (fire-and-forget) và QoS 1 (at-least-once with PUBACK)
  - QoS 2 (exactly-once) optional — phức tạp, ít dùng cho telemetry
- **Connection handling cho 1M connections:**
  - Giống Challenge 1 của Dự Án 4 (Chat Platform): epoll-based hoặc goroutine-per-conn
  - Target: ≤ 4KB memory per idle connection
  - `net.Listener` → accept → goroutine per connection (simple) hoặc epoll reactor (advanced)
- **Topic routing engine:**
  - MQTT wildcards: `+` (single level), `#` (multi level)
  - Trie-based topic matcher: O(k) lookup, k = topic depth
  - `telemetry/+/temperature` matches `telemetry/device-42/temperature`
- **Cluster support:**
  - Consistent hashing: route device to specific broker node
  - Shared subscription: load balance consumers across nodes
  - Session state: Redis-backed (persistent session across reconnects)
- **Backpressure:** Slow consumer → message queue per client → drop oldest when full

**Kỹ năng Go cần dùng:** TCP server (`net.Listener`), binary protocol parsing (`encoding/binary`), Trie data structure, `sync.Pool` cho packet buffers, `io.Reader` framing, connection lifecycle management

---

### Challenge 2: High-Throughput Time-Series Batch Writing — 1M Writes/Second to TimescaleDB

**Vấn đề:** 1M metrics/second vào TimescaleDB. Single INSERT per metric = 1M queries/second → DB will die. Phải batch, nhưng batch quá lớn → latency tăng. Batch quá nhỏ → overhead per batch.

**Yêu cầu kỹ thuật:**
- **Adaptive batching:**
  ```
  Batch rules:
  - Accumulate metrics in buffer
  - Flush when: buffer_size >= 5000 OR time_since_last_flush >= 500ms
  - Whichever comes first
  ```
- **COPY protocol (PostgreSQL):**
  - `COPY table FROM STDIN` — 10x faster than batch INSERT
  - `pgx.CopyFrom` API — binary copy, skip SQL parsing entirely
  - Target: 1M rows/second with 3 TimescaleDB nodes
- **Write pipeline:**
  - N writer goroutines (N = number of DB connections in pool)
  - Mỗi goroutine: dequeue batch from channel → COPY → ack to Kafka
  - Connection pool: `pgxpool` with 50 connections
- **Partitioning strategy:**
  - TimescaleDB hypertable: partition by time (1 hour chunks)
  - Space partition by device_id hash (distribute across disks)
- **Write amplification mitigation:**
  - Compress metrics before write: gorilla compression cho float64
  - TimescaleDB native compression: enable cho chunks > 1 hour old
  - Continuous aggregates: pre-compute 1-min, 5-min, 1-hour rollups
- **Backpressure handling:**
  - DB slow → batch buffer fills → Kafka consumer pauses
  - Circuit breaker: nếu DB connection fails → buffer to local disk

**Kỹ năng Go cần dùng:** `pgx.CopyFrom`, `pgxpool`, channel-based batching, `time.NewTimer` cho batch timeout, goroutine pool pattern, `bytes.Buffer` cho COPY payload, benchmark với `testing.B`

---

### Challenge 3: Per-Device Stateful Stream Processing — Anomaly Detection ở Scale

**Vấn đề:** Anomaly detection cần maintain state per device (running mean, stddev, last N values). Với 1M devices, lưu tất cả state trong memory = ~1M * 1KB = 1GB. Khi consumer rebalance (scale up/down), state phải migrate.

**Yêu cầu kỹ thuật:**
- **Stateful processor design:**
  ```go
  type DeviceState struct {
      DeviceID    string
      Window      [100]float64  // circular buffer, last 100 readings
      WindowIdx   int
      Sum         float64
      SumSquared  float64
      Count       int
  }
  ```
  - Mỗi Kafka partition → 1 goroutine → owns all device states in that partition
  - State stored in `map[string]*DeviceState`
- **State checkpointing:**
  - Mỗi 30 giây: serialize state → Redis (hoặc local RocksDB)
  - On consumer rebalance: load state từ Redis cho newly assigned partitions
  - Kafka offset commit **sau** state checkpoint (guarantee consistency)
- **Memory optimization:**
  - Circular buffer (fixed-size array) thay vì growing slice
  - `sync.Pool` cho `DeviceState` objects
  - LRU eviction: nếu device inactive > 1 giờ → evict state, reload on next message
- **Welford's algorithm** cho running mean/stddev:
  - O(1) per update, numerically stable
  - Không cần lưu toàn bộ window cho mean/stddev
- **Bloom filter** cho deduplication:
  - In-memory bloom filter per partition
  - Rotate mỗi 5 phút (clear old entries)
  - False positive rate: 0.01% → acceptable (duplicate telemetry = harmless)

**Kỹ năng Go cần dùng:** Circular buffer, `map` performance tuning, Kafka consumer group rebalancing hooks, serialization (`encoding/gob`), Bloom filter implementation, `math` package cho statistics, memory profiling

---

## 6. Milestones

### Milestone 1: MQTT Broker + Connection Management (Tuần 1-3)

- MQTT v3.1.1 protocol: CONNECT, PUBLISH (QoS 0+1), SUBSCRIBE
- TCP server handling 10K connections (start small)
- Topic trie: wildcard matching
- JWT-based device authentication
- **Benchmark:** Connection rate (connections/second), memory per connection
- **Test:** 10K simulated devices publishing every second

### Milestone 2: Ingestion Pipeline + TimescaleDB (Tuần 4-5)

- Kafka integration: MQTT broker produces to Kafka
- Consumer pipeline: dedup → enrich → batch write
- TimescaleDB setup: hypertable, compression, continuous aggregates
- `COPY` protocol cho high-throughput writes
- Adaptive batching: size-based + time-based flush
- **Benchmark:** End-to-end ingestion: 100K messages/second

### Milestone 3: Stream Processing + Alerting (Tuần 6-7)

- Per-device state management (Welford's algorithm)
- Anomaly detection: threshold + statistical
- State checkpointing to Redis
- Consumer rebalance handling: state migration
- Alert engine: rule evaluation, suppression, webhook delivery
- **Test:** Inject anomalous data → verify alert fires within 5s

### Milestone 4: Scale + Production (Tuần 8-10)

- MQTT broker clustering: consistent hashing, shared subscriptions
- Scale test: 100K devices, 100K msg/s sustained
- Cold storage pipeline: hourly Parquet export to MinIO
- Grafana dashboard: device metrics, system metrics
- Device command service: cloud-to-device via MQTT
- **Deliverable:** Demo IoT dashboard with simulated temperature sensors

---

## 7. Điểm Nổi Bật Cho Portfolio

- **Protocol implementation:** Building MQTT from scratch — rất ấn tượng
- **Time-series expertise:** Batch writing, compression, continuous aggregates
- **Stateful stream processing:** State management, checkpointing, rebalancing
- **IoT domain:** Booming market ở Việt Nam

---

> **Ghi chú:** IoT platform relevant cho FPT Smart Home, Viettel IoT (Smart City Đà Nẵng), VNPT (Smart Factory), và các dự án Smart City đang bùng nổ ở VN. MQTT + time-series là skill set high-demand.
