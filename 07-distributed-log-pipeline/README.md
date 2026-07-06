# 🏗️ Dự Án 7: Distributed Log Aggregation Pipeline — "GoVector"

## Domain: Observability / Infrastructure — Log Management

---

## 1. Bối Cảnh & Mô Tả

Xây dựng một **Distributed Log Aggregation Pipeline** tương tự **Vector (Datadog)**, **Fluentd**, hoặc **Logstash** — một agent/aggregator thu thập logs từ hàng nghìn servers, transform, filter, enrich, và route tới multiple destinations. Hệ thống phải:

- **Collect** logs từ multiple sources: file tailing, syslog, HTTP, Kafka
- **Transform** logs: parse (JSON, regex), filter, enrich (add metadata), sample
- **Route** tới multiple sinks: Elasticsearch, S3, Kafka, ClickHouse, stdout
- **Guarantee delivery**: at-least-once, với configurable buffer và retry
- **Plugin architecture**: dễ dàng thêm source/transform/sink mới
- **Zero data loss** khi agent crash: persistent disk buffer

Đây là bài toán thuần **I/O intensive**, nơi Go tỏa sáng với `io.Reader/Writer` composition, goroutine pipeline, và zero-copy techniques.

---

## 2. Chỉ Số Chịu Tải (SLAs)

| Metric | Target |
|---|---|
| **Log Ingestion Rate** | 500,000 events/second per aggregator node |
| **Agent (per server)** | 50,000 events/second per agent |
| **p99 Pipeline Latency** | ≤ 50ms (source → sink, excluding network to destination) |
| **Throughput** | 2 GB/second per aggregator node |
| **Buffer Capacity** | 10GB persistent disk buffer per agent |
| **Data Loss** | 0% under normal conditions, ≤ 0.01% under extreme backpressure |
| **Memory Usage** | ≤ 256MB per agent, ≤ 2GB per aggregator |
| **CPU Overhead** | ≤ 5% CPU on monitored servers (agent mode) |
| **Plugin Load Time** | ≤ 100ms per plugin |

---

## 3. Tech Stack

| Layer | Technology | Lý Do |
|---|---|---|
| **Language** | Go 1.23+ | io.Reader/Writer composition, goroutine pipelines, low memory footprint |
| **Configuration** | YAML + TOML (HCL optional) | Human-readable pipeline definition |
| **Disk Buffer** | Custom WAL (Write-Ahead Log) hoặc BadgerDB | Persistent buffer cho at-least-once delivery |
| **Internal Protocol** | gRPC + Protobuf (agent → aggregator) | Efficient binary serialization |
| **Source Plugins** | File tail, Syslog (RFC 5424), HTTP, Kafka, journald | Common log sources |
| **Sink Plugins** | Elasticsearch 8.x, Kafka, S3 (MinIO), ClickHouse, Loki | Common destinations |
| **Schema Registry** | Embedded (YAML-defined) | Log schema validation |
| **Monitoring** | Prometheus (self-monitoring) | Pipeline metrics: throughput, errors, buffer depth |
| **Deployment** | DaemonSet (agent) + Deployment (aggregator) on K8s | Sidecar agent on every node |
| **Testing** | Go testing + testcontainers-go | Integration tests with real Elasticsearch, Kafka |

---

## 4. Kiến Trúc Hệ Thống

### 4.1 High-Level Architecture

```
┌─────────────────────────────────────────────────────────┐
│                    Kubernetes Cluster                     │
│                                                          │
│  ┌─────────┐  ┌─────────┐  ┌─────────┐  ┌─────────┐   │
│  │ App Pod │  │ App Pod │  │ App Pod │  │ App Pod │   │
│  │ + Agent │  │ + Agent │  │ + Agent │  │ + Agent │   │
│  └────┬────┘  └────┬────┘  └────┬────┘  └────┬────┘   │
│       │            │            │            │          │
│       └────────────┼────────────┼────────────┘          │
│                    │            │                        │
│           ┌────────▼────────────▼────────┐              │
│           │      Aggregator Cluster       │              │
│           │  ┌──────┐ ┌──────┐ ┌──────┐  │              │
│           │  │ Agg1 │ │ Agg2 │ │ Agg3 │  │              │
│           │  └──┬───┘ └──┬───┘ └──┬───┘  │              │
│           └─────┼────────┼───────┼───────┘              │
│                 │        │       │                       │
└─────────────────┼────────┼───────┼───────────────────────┘
                  │        │       │
    ┌─────────────┼────────┼───────┼─────────────┐
    │             │        │       │             │
┌───▼───┐  ┌─────▼──┐  ┌──▼───┐  ┌▼──────┐  ┌──▼──┐
│Elastic│  │ Click  │  │ S3/  │  │ Kafka │  │Loki │
│Search │  │ House  │  │MinIO │  │       │  │     │
└───────┘  └────────┘  └──────┘  └───────┘  └─────┘


Agent Internal Architecture:
┌─────────────────────────────────────────────┐
│                   Agent                      │
│                                              │
│  ┌──────────┐   ┌────────────┐   ┌───────┐  │
│  │ Sources  │──▶│ Transforms │──▶│ Sinks │  │
│  │          │   │            │   │       │  │
│  │ • File   │   │ • Parse    │   │ • ES  │  │
│  │ • Syslog │   │ • Filter   │   │ • S3  │  │
│  │ • HTTP   │   │ • Enrich   │   │ • Kafka│  │
│  │ • Kafka  │   │ • Sample   │   │ • Loki │  │
│  └──────────┘   └────────────┘   └───┬───┘  │
│                                      │      │
│                              ┌───────▼────┐ │
│                              │ Disk Buffer│ │
│                              │   (WAL)    │ │
│                              └────────────┘ │
└─────────────────────────────────────────────┘
```

### 4.2 Data Flow — Log Pipeline

```
=== Agent Mode (per server) ===

1. [Source: File Tail]
   a. inotify/fsnotify watch log file for changes
   b. Read new lines from last checkpoint (file offset)
   c. Parse each line → LogEvent struct:
      {timestamp, source, host, message, metadata}
   d. Send to internal channel (bounded, backpressure)

2. [Transform Pipeline] (chained io.Reader-like pattern):
   a. Parse: JSON/regex → structured fields
      Input:  "2024-01-15 10:30:00 ERROR [auth-service] Login failed user=john"
      Output: {timestamp: "2024-01-15T10:30:00Z", level: "ERROR", 
               service: "auth-service", message: "Login failed", user: "john"}
   
   b. Filter: drop DEBUG logs in production
      Rule: level NOT IN ["DEBUG", "TRACE"]
   
   c. Enrich: add hostname, kubernetes pod name, region
      Add: {host: "node-42", pod: "auth-svc-abc123", region: "ap-southeast-1"}
   
   d. Sample: keep 10% of INFO logs (reduce volume)
      Rule: IF level == "INFO" THEN sample(rate=0.1)

3. [Sink: Elasticsearch]
   a. Batch events: collect 1000 events OR wait 5 seconds (whichever first)
   b. Bulk API call: POST /_bulk
   c. On success: advance checkpoint (commit file offset to disk)
   d. On failure: retry with exponential backoff
   e. On persistent failure: write to disk buffer (WAL)

4. [Disk Buffer / WAL]
   a. Append-only write to disk file
   b. Background goroutine: retry sending buffered events
   c. On successful retry: truncate WAL
   d. Checkpoint: {file_path, offset, last_sent_timestamp}

=== Aggregator Mode ===

1. [gRPC Server] receive events from agents
2. [Fan-in] merge events from multiple agents
3. [Transform] apply aggregator-level transforms:
   - Cross-server correlation (trace_id joining)
   - Deduplication (same event from multiple agents)
   - Aggregation (count errors per service per minute)
4. [Fan-out] route to multiple sinks simultaneously:
   - Errors → Elasticsearch (fast search)
   - All logs → S3 (cheap long-term storage)
   - Metrics → ClickHouse (OLAP analytics)

=== Pipeline Configuration (YAML) ===

sources:
  app_logs:
    type: file
    paths: ["/var/log/app/*.log"]
    encoding: utf-8
    
  syslog:
    type: syslog
    address: "0.0.0.0:514"
    protocol: tcp

transforms:
  parse_json:
    type: json_parser
    inputs: ["app_logs"]
    field: message
    
  filter_debug:
    type: filter
    inputs: ["parse_json"]
    condition: '.level != "DEBUG"'
    
  add_metadata:
    type: enrich
    inputs: ["filter_debug"]
    fields:
      environment: "production"
      region: "{{REGION}}"

sinks:
  elasticsearch:
    type: elasticsearch
    inputs: ["add_metadata"]
    endpoint: "https://es-cluster:9200"
    index: "logs-%Y-%m-%d"
    batch_size: 1000
    batch_timeout_ms: 5000
    
  s3_archive:
    type: s3
    inputs: ["add_metadata"]
    bucket: "log-archive"
    prefix: "logs/{{YYYY}}/{{MM}}/{{DD}}/"
    compression: gzip
```

### 4.3 Microservices / Components Breakdown

| Component | Responsibility |
|---|---|
| **Agent** | Lightweight daemon, file tailing, local transforms, forward to aggregator |
| **Aggregator** | Receive from agents, heavy transforms, fan-out to multiple sinks |
| **Source Plugins** | File, Syslog, HTTP endpoint, Kafka consumer, journald |
| **Transform Plugins** | JSON parser, Regex parser, Filter, Enrich, Sample, Aggregate |
| **Sink Plugins** | Elasticsearch, Kafka, S3, ClickHouse, Loki, stdout |
| **WAL (Disk Buffer)** | Persistent buffer, crash recovery, replay |
| **Config Manager** | YAML parsing, pipeline graph construction, hot-reload |
| **Health/Metrics** | Self-monitoring, Prometheus metrics endpoint |

---

## 5. Core Golang Challenges

### Challenge 1: Pipeline Architecture — Composable io.Reader/Writer Chains

**Vấn đề:** Pipeline có N stages (source → transform1 → transform2 → ... → sink). Mỗi stage phải composable, replaceable, và testable. Data phải flow qua pipeline mà **không copy unnecessarily** — với 2GB/s throughput, mỗi copy tốn CPU.

**Yêu cầu kỹ thuật:**
- **Pipeline abstraction** sử dụng Go interfaces:
  ```go
  type Source interface { Read(ctx context.Context) <-chan Event }
  type Transform interface { Process(ctx context.Context, in <-chan Event) <-chan Event }
  type Sink interface { Write(ctx context.Context, events []Event) error }
  ```
- **Channel-based pipeline** (CSP model):
  - Mỗi stage là 1 goroutine reading từ input channel, writing tới output channel
  - Bounded channels cho backpressure
  - Pipeline graph construction từ YAML config
- **Zero-copy techniques:**
  - `io.Copy` giữa source và sink khi không cần transform
  - `bytes.Buffer` pool (`sync.Pool`) cho intermediate buffers
  - `unsafe.String` / `unsafe.Slice` cho zero-copy string↔[]byte conversion
  - `io.Pipe` cho streaming between goroutines
- **Graceful pipeline shutdown:**
  - Source stops → close channel → Transform drains → close channel → Sink flushes
  - `context.Context` cancellation propagates through entire pipeline

**Kỹ năng Go cần dùng:** Interface design, channel pipelines (fan-in, fan-out), `io.Reader`/`io.Writer` composition, `sync.Pool`, `context.Context` cancellation, `io.Pipe`, pipeline pattern

---

### Challenge 2: Write-Ahead Log (WAL) — Crash-Safe Persistent Buffer

**Vấn đề:** Agent crash giữa lúc gửi logs → data loss. Cần persistent buffer trên disk mà vẫn đảm bảo write throughput cao. WAL phải handle: crash recovery, truncation, rotation, và concurrent read/write.

**Yêu cầu kỹ thuật:**
- **WAL design:**
  - Append-only file: mỗi entry = `[length(4 bytes)][checksum(4 bytes)][data(N bytes)]`
  - Multiple segment files: rotate khi segment > 64MB
  - `fsync` strategy: configurable (every write vs. every N writes vs. every T ms)
  - Crash recovery: scan từ đầu, verify checksum, skip corrupted entries
- **Concurrent access:**
  - Single writer (append goroutine)
  - Single reader (retry goroutine)
  - Lock-free: writer appends at tail, reader reads from head
  - Memory-mapped I/O (`mmap`) cho read path (optional, benchmark để compare)
- **Backpressure integration:**
  - Khi sink fails → events go to WAL instead of dropping
  - WAL full (10GB limit) → start dropping oldest events (LRU eviction from WAL)
  - Metrics: WAL depth, write rate, read rate
- **File I/O optimization:**
  - Buffered writes: `bufio.Writer` với 64KB buffer
  - Direct I/O: bypass OS page cache cho WAL writes (optional, Linux only)
  - Pre-allocate file space: `fallocate` syscall

**Kỹ năng Go cần dùng:** `os.File` operations, `bufio.Writer`, `encoding/binary` cho framing, `hash/crc32` cho checksum, `syscall.Mmap`, `syscall.Fsync`, file rotation logic, benchmark I/O patterns

---

### Challenge 3: Plugin System — Runtime-Extensible Architecture

**Vấn đề:** Hệ thống cần support nhiều sources, transforms, và sinks khác nhau. Hard-code tất cả thì monolithic. Cần plugin system cho phép extend mà không recompile core.

**Yêu cầu kỹ thuật:**
- **Option 1: Interface-based plugins (compile-time)**
  - Define interfaces: `Source`, `Transform`, `Sink`
  - Registry pattern: `Register("elasticsearch", NewElasticsearchSink)`
  - Pro: Type-safe, no overhead. Con: Need recompile để add plugin
- **Option 2: Go Plugin (runtime, .so files)**
  - `plugin.Open("my_sink.so")` → `plugin.Lookup("NewSink")`
  - Pro: Runtime extensible. Con: CGo dependency, OS-specific, fragile
- **Option 3: HashiCorp go-plugin (gRPC-based)**
  - Plugin chạy as separate process, communicate qua gRPC
  - Pro: Language-agnostic, crash isolation. Con: Serialization overhead
- **Recommended: Option 1 + Optional Option 3** cho third-party plugins
- **Plugin lifecycle management:**
  - Init → Configure → Start → Process → Stop → Cleanup
  - Health check per plugin
  - Crash isolation: plugin panic → recover → restart plugin, không crash pipeline
- **Configuration-driven pipeline:**
  - YAML config → build pipeline graph (DAG) → validate (no cycles) → instantiate plugins → wire channels

**Kỹ năng Go cần dùng:** Interface design, registry pattern, `plugin` package, `hashicorp/go-plugin`, `reflect` (optional, cho dynamic config binding), `recover()` cho crash isolation, DAG validation (topological sort)

---

## 6. Milestones

### Milestone 1: Core Pipeline Engine + File Source (Tuần 1-3)

- Define core interfaces: Source, Transform, Sink
- Channel-based pipeline engine: wire stages, propagate backpressure
- File source: `fsnotify` file watching, tail -f semantics, offset tracking
- Stdout sink (for testing)
- YAML configuration parser
- Pipeline lifecycle: start, graceful stop
- **Test:** Tail a log file, parse JSON, output to stdout
- **Benchmark:** Throughput (events/sec) with varying pipeline depth

### Milestone 2: Transforms + Multiple Sinks (Tuần 4-5)

- JSON parser transform
- Regex parser transform  
- Filter transform (conditional drop)
- Enrich transform (add fields)
- Elasticsearch sink (bulk API)
- Kafka sink
- Fan-out: route to multiple sinks simultaneously
- **Test:** Complex pipeline: file → parse → filter → [ES + Kafka]

### Milestone 3: WAL + Delivery Guarantees (Tuần 6-7)

- WAL implementation: append, read, truncate, rotate
- Crash recovery: checkpoint + WAL replay
- Integration: sink failure → WAL buffer → retry → resume
- At-least-once delivery guarantee verification
- **Test:** Kill agent mid-send, restart, verify zero data loss
- **Benchmark:** WAL write throughput, recovery time

### Milestone 4: Aggregator + Production Features (Tuần 8-10)

- gRPC aggregator: receive events from agents
- Agent → Aggregator forwarding with buffering
- Plugin registry + dynamic pipeline construction
- Self-monitoring: Prometheus metrics (throughput, errors, buffer depth, latency)
- Hot config reload (SIGHUP → re-read YAML → rebuild pipeline)
- **Deliverable:** Deploy agents on 3 servers, aggregate to Elasticsearch, Grafana dashboard

---

## 7. Điểm Nổi Bật Cho Portfolio

- **I/O programming expertise**: WAL, file tailing, zero-copy, buffer management
- **Software architecture**: Plugin system, pipeline pattern, configuration-driven
- **Production reliability**: At-least-once delivery, crash recovery, backpressure
- **Infrastructure tooling**: Hệ thống mà SRE/Platform team build — rất ấn tượng trong interview

---

> **Ghi chú:** Logging pipeline là infrastructure cốt lõi ở mọi công ty. VNG, FPT, Viettel đều có internal log aggregation systems. Hiểu sâu về I/O, WAL, và pipeline patterns là differentiator mạnh cho Platform Engineer role.
