# 🏗️ Dự Án 2: Distributed Task Scheduler — "GoSched"

## Domain: Infrastructure / Platform Engineering

---

## 1. Bối Cảnh & Mô Tả

Xây dựng một **Distributed Task Scheduler** tương tự Uber's Cherami, Airflow Executor, hoặc Temporal (nhưng lightweight hơn). Hệ thống cho phép:

- **Schedule tasks** theo cron expression hoặc one-time delay
- **Distribute tasks** across worker cluster với load balancing
- **Guarantee at-least-once execution** với retry + dead letter queue
- **Support task dependencies** (DAG — Directed Acyclic Graph)
- **Horizontal scaling** cho cả scheduler và worker

Đây là bài toán kinh điển về distributed systems: Leader Election, Consistent Hashing, và Exactly-once semantics.

---

## 2. Chỉ Số Chịu Tải (SLAs)

| Metric | Target |
|---|---|
| **Scheduled Tasks** | 10 triệu active tasks |
| **Task Dispatch RPS** | 50,000 tasks/second (peak) |
| **Scheduling Accuracy** | Sai lệch ≤ 1 giây so với scheduled time |
| **p99 Dispatch Latency** | ≤ 100ms (từ trigger time đến worker nhận task) |
| **Task Execution Timeout** | Configurable per task (default 5 phút) |
| **Retry Policy** | Exponential backoff, max 5 retries |
| **Availability** | 99.99% (scheduler không được down) |
| **Data Durability** | Zero task loss (persisted before ack) |

---

## 3. Tech Stack

| Layer | Technology | Lý Do |
|---|---|---|
| **Language** | Go 1.23+ | Native concurrency, timer management, low overhead |
| **API Layer** | gRPC + gRPC-Gateway (REST adapter) | Strongly-typed contracts, streaming cho task status |
| **Task Metadata Store** | PostgreSQL 16 + pgx driver | ACID cho task state machine, SKIP LOCKED cho distributed dequeue |
| **Time-series Index** | Redis Sorted Set (ZRANGEBYSCORE) | O(log N) lookup cho tasks due at time T |
| **Coordination** | etcd 3.5 (Leader Election + Distributed Lock) | Raft-based consensus, Watch API cho config changes |
| **Message Queue** | Apache Kafka 3.x | Task dispatch to workers, dead letter queue |
| **Worker Communication** | gRPC bidirectional streaming | Real-time task assignment + heartbeat |
| **Monitoring** | Prometheus + Grafana + OpenTelemetry | Task execution metrics, queue depth, worker health |
| **Container** | Docker + Kubernetes | Worker auto-scaling based on queue depth |
| **Schema Migration** | golang-migrate | Database version control |

---

## 4. Kiến Trúc Hệ Thống

### 4.1 High-Level Architecture

```
┌─────────────┐      ┌─────────────┐      ┌─────────────┐
│   Client     │      │   Client     │      │   Client     │
│  (SDK/API)   │      │  (SDK/API)   │      │  (Web UI)    │
└──────┬───────┘      └──────┬───────┘      └──────┬───────┘
       │                     │                     │
       └─────────────────────┼─────────────────────┘
                             │
                    ┌────────▼────────┐
                    │   API Gateway   │
                    │  (gRPC-Gateway) │
                    └────────┬────────┘
                             │
          ┌──────────────────┼──────────────────┐
          │                  │                  │
   ┌──────▼──────┐   ┌──────▼──────┐   ┌──────▼──────┐
   │  Scheduler  │   │  Scheduler  │   │  Scheduler  │
   │   Node 1    │   │   Node 2    │   │   Node 3    │
   │  (LEADER)   │   │ (FOLLOWER)  │   │ (FOLLOWER)  │
   └──────┬──────┘   └─────────────┘   └─────────────┘
          │
          │  Leader Election via etcd
          │
   ┌──────▼──────────────────────────────────────┐
   │              Dispatch Layer                  │
   │  ┌─────────┐  ┌─────────┐  ┌─────────┐     │
   │  │Partition│  │Partition│  │Partition│     │
   │  │   0     │  │   1     │  │   2     │     │
   │  └────┬────┘  └────┬────┘  └────┬────┘     │
   └───────┼─────────────┼─────────────┼─────────┘
           │             │             │
    ┌──────▼───┐  ┌──────▼───┐  ┌─────▼────┐
    │  Kafka   │  │  Kafka   │  │  Kafka   │
    │ Topic P0 │  │ Topic P1 │  │ Topic P2 │
    └──────┬───┘  └──────┬───┘  └─────┬────┘
           │             │             │
   ┌───────▼──┐   ┌──────▼───┐  ┌─────▼────┐
   │ Worker   │   │ Worker   │  │ Worker   │
   │ Group A  │   │ Group B  │  │ Group C  │
   └──────────┘   └──────────┘  └──────────┘

   Storage Layer:
   ┌──────────┐  ┌──────────┐  ┌──────────┐
   │PostgreSQL│  │  Redis   │  │   etcd   │
   │(Task DB) │  │(Time Idx)│  │(Coord.)  │
   └──────────┘  └──────────┘  └──────────┘
```

### 4.2 Data Flow

```
=== Task Creation Flow ===
1. Client ──gRPC──▶ API Gateway ──▶ Scheduler (any node)
2. Scheduler:
   a. Validate task payload + cron expression
   b. INSERT task vào PostgreSQL (state: PENDING)
   c. ZADD task_id vào Redis Sorted Set (score = next_fire_time as unix timestamp)
   d. Return task_id to client

=== Task Dispatch Flow (Leader only) ===
1. Leader Scheduler chạy Ticker loop mỗi 100ms:
   a. ZRANGEBYSCORE redis_key 0 {now} LIMIT 0 1000 → lấy tasks đến hạn
   b. Với mỗi task:
      ├─ PostgreSQL: UPDATE state = DISPATCHED (optimistic lock với version)
      ├─ Kafka: Produce task message to partition (hash by task_id)
      └─ Redis: ZREM task_id from sorted set
   c. Nếu task là recurring (cron): tính next_fire_time, ZADD lại vào Redis

=== Task Execution Flow ===
1. Worker Group consume từ Kafka partition
2. Worker:
   a. Deserialize task payload
   b. Execute task handler (user-defined function)
   c. Gửi heartbeat mỗi 30s qua gRPC stream → Scheduler
   d. On success: gRPC call → Scheduler → UPDATE state = COMPLETED
   e. On failure: Scheduler retry logic (exponential backoff)
   f. On timeout (no heartbeat): Scheduler re-dispatch to another worker

=== DAG Execution Flow ===
1. Client submit DAG definition (tasks + dependencies)
2. Scheduler:
   a. Topological sort DAG
   b. Dispatch root tasks (no dependencies)
   c. On task completion → check dependent tasks → dispatch nếu all parents completed
   d. Track DAG state: RUNNING → COMPLETED / FAILED / PARTIAL
```

### 4.3 Microservices Breakdown

| Service | Responsibility |
|---|---|
| **API Service** | gRPC + REST endpoints, request validation, authentication |
| **Scheduler Service** | Leader election, time-wheel scanning, task dispatch, DAG orchestration |
| **Worker Service** | Task execution runtime, heartbeat, result reporting |
| **Task State Service** | PostgreSQL CRUD, state machine transitions, audit log |
| **Notification Service** | Webhook/callback khi task complete/fail |
| **Admin Dashboard** | Web UI hiển thị task status, retry history, DAG visualization |

---

## 5. Core Golang Challenges

### Challenge 1: Hierarchical Timing Wheel — High-Resolution Timer Management

**Vấn đề:** Quản lý 10 triệu scheduled tasks với accuracy 1 giây. Không thể dùng `time.AfterFunc` cho mỗi task (10M goroutines = OOM). Không thể scan toàn bộ Redis mỗi giây (quá chậm).

**Yêu cầu kỹ thuật:**
- Implement **Hierarchical Timing Wheel** (như Kafka's `TimingWheel`):
  - Wheel level 1: 1-second resolution, 60 slots
  - Wheel level 2: 1-minute resolution, 60 slots  
  - Wheel level 3: 1-hour resolution, 24 slots
- Mỗi slot là một linked list các task IDs
- Tick mỗi 100ms, advance wheel pointer, cascade từ level cao xuống level thấp
- In-memory timing wheel + Redis backup (crash recovery)
- **Critical:** Timing wheel phải thread-safe — multiple goroutines add/remove tasks concurrently

**Kỹ năng Go cần dùng:** Custom data structures, `sync.Mutex` fine-grained locking (per-slot lock thay vì global lock), `time.Ticker`, linked list implementation, `container/heap` cho priority queue alternative

---

### Challenge 2: Leader Election + Partition Assignment với Graceful Failover

**Vấn đề:** Chỉ Leader mới được dispatch tasks. Khi Leader crash, Follower phải take over **trong vòng 3 giây** mà không miss bất kỳ task nào. Đồng thời, tasks phải được partition across scheduler nodes để scale horizontally.

**Yêu cầu kỹ thuật:**
- etcd-based Leader Election sử dụng `clientv3/concurrency` package
- Implement `Campaign` pattern: Session lease + KeepAlive
- On leadership change:
  - New leader: Load timing wheel state từ Redis, resume scanning
  - Old leader: Stop dispatching, drain in-flight tasks, release lock
- Partition assignment: Consistent hashing ring — mỗi scheduler node own một range of task IDs
- Handle split-brain: etcd lease TTL đủ ngắn (5s) để detect failure nhanh
- **Graceful shutdown:** `signal.NotifyContext`, drain goroutines, persist state trước khi exit

**Kỹ năng Go cần dùng:** `clientv3` etcd client, `concurrency.Election`, `context.Context` propagation, `sync.WaitGroup` cho graceful shutdown, consistent hashing implementation

---

### Challenge 3: Goroutine Lifecycle Management — Worker Pool với Backpressure

**Vấn đề:** Worker Service chạy user-defined tasks. Nếu không control, một burst 50K tasks có thể spawn 50K goroutines → OOM. Tasks có thể hang (infinite loop) → goroutine leak. Cần bounded worker pool với proper lifecycle management.

**Yêu cầu kỹ thuật:**
- Implement **Bounded Worker Pool** pattern:
  - Fixed-size pool (configurable, e.g., 1000 workers)
  - Buffered channel làm job queue (backpressure khi full)
  - Mỗi worker goroutine: long-lived, pick job từ channel
- **Task timeout enforcement:**
  - `context.WithTimeout` per task
  - Nếu task không respect context → forceful cancellation (đây là bài toán không thể giải hoàn hảo trong Go — document trade-offs)
- **Goroutine leak detection:**
  - `runtime.NumGoroutine()` monitoring
  - Implement goroutine registry: track active goroutines, detect leaked ones
- **Backpressure propagation:** Khi worker pool full → Kafka consumer pause → không pull thêm messages

**Kỹ năng Go cần dùng:** Channel patterns (fan-out, fan-in), `semaphore.Weighted`, `context.WithCancel`, `runtime.NumGoroutine`, worker pool pattern, `select` với `ctx.Done()`

---

## 6. Milestones

### Milestone 1: Core Scheduler + Timing Wheel (Tuần 1-3)

- Setup project structure (Clean Architecture / Hexagonal)
- Implement Hierarchical Timing Wheel data structure
- Unit test timing wheel: add, remove, advance, cascade
- Simple in-memory task store (interface-based, swap later)
- Single-node scheduler: tick loop, dispatch tasks to stdout
- **Benchmark:** Add 1M tasks, verify timing accuracy ≤ 1s deviation

### Milestone 2: Distributed Coordination + Persistence (Tuần 4-5)

- PostgreSQL integration: task CRUD, state machine (PENDING → DISPATCHED → RUNNING → COMPLETED/FAILED)
- Redis Sorted Set integration: time index backup
- etcd Leader Election: implement Campaign, test failover
- Partition assignment: consistent hashing ring
- **Test:** Simulate leader crash, verify new leader picks up within 3s

### Milestone 3: Worker Pool + Task Execution (Tuần 6-7)

- gRPC service: task dispatch + heartbeat streaming
- Bounded Worker Pool implementation
- Kafka integration: dispatch tasks to Kafka, workers consume
- Retry logic: exponential backoff, dead letter queue
- Task timeout enforcement + goroutine leak detection
- **Test:** Load test 50K concurrent tasks, verify no goroutine leak

### Milestone 4: DAG Support + Observability (Tuần 8-9)

- DAG definition format (YAML/JSON)
- Topological sort + dependency tracking
- DAG execution engine: trigger dependents on completion
- Prometheus metrics: queue depth, task latency histogram, worker utilization
- OpenTelemetry tracing: trace một task từ submit → dispatch → execute → complete
- **Deliverable:** Demo DAG workflow (e.g., ETL pipeline: extract → transform → load)

---

## 7. Điểm Nổi Bật Cho Portfolio

- **Distributed systems fundamentals:** Leader election, consensus, partitioning
- **Data structure design:** Timing wheel — ít ai implement từ đầu
- **Production patterns:** Backpressure, graceful shutdown, crash recovery
- **Directly comparable** với Temporal, Airflow — cho thấy bạn hiểu infrastructure ở level sâu

---

> **Ghi chú:** Pattern này được dùng rộng rãi ở VNG (ZaloPay task processing), Tiki (order processing pipeline), và MoMo (scheduled payment processing).
