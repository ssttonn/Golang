# 🏗️ Dự Án 4: Real-time Chat Platform — "GoChat"

## Domain: Social / Communication — Messaging Infrastructure

---

## 1. Bối Cảnh & Mô Tả

Xây dựng **backend infrastructure cho một messaging platform** tương tự Zalo, Telegram, hoặc Slack. Hệ thống phải:

- Hỗ trợ **1:1 chat** và **group chat** (lên đến 100K members/group)
- **Real-time message delivery** với WebSocket persistent connections
- **Offline message queue** — user offline nhận tin khi online lại
- **Message ordering guarantee** — tin nhắn hiển thị đúng thứ tự
- **Read receipts** và **typing indicators** real-time
- **Media upload** support (ảnh, video, file)
- **Horizontal scaling** — mỗi server handle 500K concurrent WebSocket connections

Đây là bài toán kinh điển về **connection management**, **pub/sub fanout**, và **ordering** trong distributed systems.

---

## 2. Chỉ Số Chịu Tải (SLAs)

| Metric | Target |
|---|---|
| **Concurrent Connections** | 10 triệu WebSocket connections (across cluster) |
| **Messages/second** | 500,000 messages/second (peak) |
| **Message Delivery Latency** | ≤ 100ms (sender → receiver, cả 2 online) |
| **p99 Latency** | ≤ 200ms |
| **Offline Queue Size** | ≤ 10,000 messages per user |
| **Group Size** | Lên đến 100,000 members |
| **Group Fanout Latency** | ≤ 500ms cho group 10K members |
| **Message Retention** | 1 năm hot storage, 7 năm cold archive |
| **Availability** | 99.95% |
| **Connection per Server** | 500K concurrent WebSocket connections |

---

## 3. Tech Stack

| Layer | Technology | Lý Do |
|---|---|---|
| **Language** | Go 1.23+ | Goroutine-per-connection model, epoll-efficient |
| **WebSocket** | `gobwas/ws` hoặc `nhooyr.io/websocket` | Memory-efficient WebSocket (avoid `gorilla/websocket` overhead) |
| **Protocol** | Custom binary protocol (Protobuf over WebSocket) | Bandwidth efficiency, smaller payload than JSON |
| **Connection Registry** | In-memory + Redis Pub/Sub | Track which user connected to which server |
| **Message Store** | TiDB (hoặc CockroachDB) | Distributed SQL, range-based sharding by conversation_id |
| **Message Queue** | Apache Kafka 3.x | Message ordering guarantee per partition, replay capability |
| **Cache** | Redis Cluster 7.x | Recent messages cache, online status, typing indicators |
| **Object Storage** | MinIO (S3-compatible) | Media file storage |
| **Search** | Elasticsearch 8.x | Full-text message search |
| **Push Notification** | Firebase Cloud Messaging (FCM) / APNs | Offline push notifications |
| **Service Mesh** | Istio on Kubernetes | mTLS, traffic management |
| **Monitoring** | Prometheus + Grafana + Loki | Metrics + logs aggregation |

---

## 4. Kiến Trúc Hệ Thống

### 4.1 High-Level Architecture

```
┌──────────┐  ┌──────────┐  ┌──────────┐
│  Mobile  │  │   Web    │  │ Desktop  │
│   App    │  │  Client  │  │  Client  │
└────┬─────┘  └────┬─────┘  └────┬─────┘
     │  WebSocket   │  WebSocket  │
     └──────────────┼─────────────┘
                    │
           ┌────────▼────────┐
           │   L4 Load       │   (TCP-level, sticky sessions)
           │   Balancer      │
           └────────┬────────┘
                    │
     ┌──────────────┼──────────────┐
     │              │              │
┌────▼─────┐  ┌────▼─────┐  ┌────▼─────┐
│ Gateway  │  │ Gateway  │  │ Gateway  │
│ Server 1 │  │ Server 2 │  │ Server 3 │
│(500K conn)│ │(500K conn)│ │(500K conn)│
└────┬─────┘  └────┬─────┘  └────┬─────┘
     │              │              │
     └──────────────┼──────────────┘
                    │
          ┌─────────┼─────────────────┐
          │         │                 │
   ┌──────▼──┐  ┌───▼──────┐  ┌──────▼──────┐
   │ Chat    │  │ Presence │  │  Push       │
   │ Service │  │ Service  │  │ Notification│
   │ (gRPC)  │  │ (gRPC)   │  │ Service     │
   └────┬────┘  └──────────┘  └─────────────┘
        │
   ┌────▼─────────────────────────────────┐
   │          Message Router               │
   │  (Redis Pub/Sub + Kafka)              │
   └────┬────────────┬────────────┬───────┘
        │            │            │
  ┌─────▼───┐  ┌─────▼───┐  ┌───▼─────┐
  │  TiDB   │  │  Redis  │  │  MinIO  │
  │(Messages)│ │ (Cache) │  │ (Media) │
  └─────────┘  └─────────┘  └─────────┘
```

### 4.2 Data Flow — Send Message

```
=== 1:1 Message Flow ===

1. [Sender Client] ──WebSocket frame──▶ [Gateway Server A]
   Payload: Protobuf {msg_id, conv_id, sender_id, receiver_id, content, timestamp}

2. [Gateway A] xử lý:
   a. Validate auth token (JWT từ initial handshake)
   b. Rate limit check (per user, in-memory token bucket)
   c. gRPC call → [Chat Service]: SendMessage(msg)

3. [Chat Service]:
   a. Generate server-side message ID (Snowflake ID — time-ordered)
   b. Validate: sender thuộc conversation, content size ≤ 64KB
   c. Kafka Produce: topic "messages", partition = hash(conv_id)
      → Đảm bảo messages cùng conversation nằm cùng partition → ordering!
   d. Return {msg_id, server_timestamp} → Gateway A → Sender (ACK)

4. [Message Consumer] consume from Kafka:
   a. Persist to TiDB: INSERT message (idempotent by msg_id)
   b. Update Redis cache: LPUSH recent_messages:{conv_id}
   c. Lookup receiver's connected Gateway:
      Redis GET user_session:{receiver_id} → gateway_server_id
   
   d. Nếu receiver ONLINE:
      Redis PUBLISH channel:{gateway_server_id}:{receiver_id} → message payload
      → [Gateway B] nhận message qua Redis Sub → push qua WebSocket → Receiver
   
   e. Nếu receiver OFFLINE:
      Redis LPUSH offline_queue:{receiver_id} → message
      gRPC call → [Push Notification Service] → FCM/APNs

=== Group Message Flow (10K members) ===

1. [Sender] → [Gateway] → [Chat Service] → Kafka (same as 1:1)

2. [Group Fanout Consumer]:
   a. Load group member list từ cache/DB
   b. Fanout strategy (based on group size):
      
      Small group (≤ 500 members): 
      → Write-time fanout: push message vào mỗi member's inbox
      
      Large group (> 500 members):
      → Read-time fanout: chỉ write 1 bản vào group timeline
      → Members pull khi online (lazy fanout)
   
   c. Batch lookup online members → batch Redis PUBLISH

=== Typing Indicator Flow ===
1. [User A typing] ──WebSocket──▶ [Gateway]
2. [Gateway] ──Redis PUBLISH──▶ [Gateway hosting User B]
3. [Gateway] ──WebSocket──▶ [User B sees "typing..."]
   (No persistence, fire-and-forget, UDP-like semantics)
```

### 4.3 Microservices Breakdown

| Service | Responsibility |
|---|---|
| **Gateway Service** | WebSocket connection management, protocol handling, auth |
| **Chat Service** | Message validation, ID generation, Kafka produce |
| **Message Consumer** | Kafka consume, persist to DB, trigger routing |
| **Message Router** | Redis Pub/Sub fanout, offline queue management |
| **Presence Service** | Online/offline status, last seen, typing indicators |
| **Group Service** | Group CRUD, member management, fanout strategy |
| **Push Service** | FCM/APNs integration, offline notification delivery |
| **Media Service** | Upload to MinIO, generate thumbnails, virus scan |
| **Search Service** | Elasticsearch indexing, message search |
| **Sync Service** | Client reconnect → sync missed messages từ offline queue |

---

## 5. Core Golang Challenges

### Challenge 1: 500K Concurrent WebSocket Connections — Memory-Efficient Connection Management

**Vấn đề:** Mỗi server cần handle 500K persistent WebSocket connections. Nếu dùng `gorilla/websocket` mặc định, mỗi connection = 2 goroutines (read + write) = 1M goroutines/server. Mỗi goroutine stack = 8KB → **8GB chỉ cho goroutine stacks**. Chưa kể buffer memory.

**Yêu cầu kỹ thuật:**
- Sử dụng **`gobwas/ws`** hoặc tự implement WebSocket upgrade:
  - Không allocate read goroutine per connection
  - Sử dụng **epoll/kqueue** (via `gobwas/ws/wsutil` hoặc `easygo/netpoll`) để multiplex
  - Chỉ spawn goroutine khi connection có data ready (event-driven, không polling)
- **Connection pool architecture:**
  - 1 write goroutine per connection (buffered channel as write queue)
  - N reader goroutines shared across all connections (epoll reactor pattern)
  - Target: ≤ 4KB memory per idle connection
- **Buffer management:**
  - `sync.Pool` cho read/write buffers
  - Upgrade buffers: chỉ alloc khi handshake, release ngay sau
- **Connection registry:**
  - `sync.Map` hoặc sharded map (giảm contention) cho user_id → connection mapping
  - Heartbeat/ping-pong mỗi 30s, cleanup stale connections

**Kỹ năng Go cần dùng:** `syscall.EpollWait` (Linux) / `syscall.Kevent` (macOS), `gobwas/ws`, `sync.Pool`, `sync.Map`, unsafe memory management, `runtime.SetFinalizer`, file descriptor management

---

### Challenge 2: Message Ordering + Exactly-Once Delivery trong Distributed System

**Vấn đề:** 2 messages gửi cùng lúc vào cùng conversation phải hiển thị **đúng thứ tự** ở receiver. Nhưng messages có thể đi qua different Kafka partitions, different consumers, different Gateway servers. Network reordering, consumer restart, duplicate delivery — tất cả đều có thể phá vỡ ordering.

**Yêu cầu kỹ thuật:**
- **Ordering guarantee:**
  - Kafka partition key = `conversation_id` → tất cả messages cùng conversation vào cùng partition → ordered within partition
  - Consumer: single goroutine per partition (không parallel consume trong cùng partition)
  - Message ID dùng **Snowflake algorithm**: timestamp-based, globally sortable
- **Exactly-once delivery:**
  - Kafka consumer offset commit **sau khi** DB write thành công
  - Idempotent INSERT: `INSERT ... ON CONFLICT (msg_id) DO NOTHING`
  - Consumer crash → restart từ last committed offset → replay → idempotent write → no duplicate
- **Client-side ordering:**
  - Server gắn `sequence_number` per conversation
  - Client sort by sequence_number, detect gaps, request missing messages
- **Split-brain scenario:** 2 consumers claim same partition → fencing token pattern

**Kỹ năng Go cần dùng:** Kafka consumer group rebalancing handling, `sync.Mutex` per-conversation locking, Snowflake ID generator (atomic counter + timestamp), channel-based sequential processing

---

### Challenge 3: Write-time vs Read-time Fanout — Dynamic Strategy cho Group Messages

**Vấn đề:** Group có 100K members. Nếu write-time fanout (push vào mỗi member inbox) → 100K writes per message → chậm. Nếu read-time fanout (mỗi member tự pull) → read amplification cho active users. Cần **dynamic strategy** dựa trên group size và member activity.

**Yêu cầu kỹ thuật:**
- **Hybrid fanout engine:**
  ```
  if group_size ≤ 500:
      write_time_fanout()  // push vào mỗi member's inbox
  elif group_size ≤ 10000:
      selective_fanout()   // push cho online members, queue cho offline
  else:
      read_time_fanout()   // write 1 bản, members pull on demand
  ```
- **Selective fanout implementation:**
  - Batch lookup online members từ Presence Service
  - Parallel push qua Redis Pub/Sub (batch PUBLISH)
  - Worker pool giới hạn concurrent fanout goroutines
- **Read-time fanout optimization:**
  - Timeline per group (sorted by msg_id)
  - Client track `last_read_msg_id`, pull incremental
  - Cursor-based pagination
- **Hot group detection:** Nếu group có > 1000 messages/phút → rate limit + collapse notifications ("99+ new messages")

**Kỹ năng Go cần dùng:** Strategy pattern, `sync.Pool` cho fanout buffers, worker pool pattern, batch processing, `context.WithTimeout` cho fanout deadline, metrics-driven strategy switching

---

## 6. Milestones

### Milestone 1: WebSocket Gateway + Connection Management (Tuần 1-3)

- Setup `gobwas/ws` WebSocket server
- Implement epoll-based connection multiplexing (hoặc goroutine-per-conn for macOS dev)
- Connection registry: `sync.Map` hoặc sharded map
- Heartbeat/ping-pong mechanism
- Authentication: JWT token verification on upgrade
- **Benchmark:** Load test với `websocket-bench`, target 100K connections on single machine
- **Profile:** Memory usage per connection, goroutine count

### Milestone 2: Chat Service + Message Pipeline (Tuần 4-5)

- gRPC Chat Service: SendMessage, GetHistory
- Snowflake ID generator
- Kafka producer: ordered message publishing (partition by conv_id)
- Kafka consumer: persist to TiDB, update Redis cache
- Message ordering verification test
- **Test:** Send 10K messages rapidly in same conversation, verify ordering at receiver

### Milestone 3: Message Routing + Fanout (Tuần 6-7)

- Redis Pub/Sub: route messages to correct Gateway
- Online/offline detection + offline queue
- Group message fanout: implement hybrid strategy
- Push notification integration (FCM mock)
- **Test:** Group with 10K members, measure fanout latency

### Milestone 4: Production Hardening + Features (Tuần 8-10)

- Read receipts + typing indicators
- Message search with Elasticsearch
- Media upload pipeline (MinIO + thumbnail generation)
- Client reconnection + sync protocol
- Prometheus metrics: connection count, message throughput, fanout latency
- End-to-end load test: 1M connections, 100K messages/second
- **Deliverable:** Demo chat application (simple web client)

---

## 7. Điểm Nổi Bật Cho Portfolio

- **Massive concurrent connections:** Chứng minh expertise ở OS-level networking trong Go
- **Pub/Sub architecture:** Pattern core của real-time systems
- **Hybrid fanout:** Không ai implement trong tutorial — đây là production knowledge
- **Directly comparable** với Zalo backend, Telegram, Discord

---

> **Ghi chú:** Dự án này cực kỳ relevant cho VNG (Zalo backend), SEA Group (Shopee Chat), và các startup chat/social ở Việt Nam. Connection management ở scale 500K/server là kiến thức quý hiếm.
