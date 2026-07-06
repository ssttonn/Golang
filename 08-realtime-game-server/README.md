# 🏗️ Dự Án 8: Real-time Multiplayer Game Server — "GoArena"

## Domain: Gaming — Real-time Multiplayer Infrastructure

---

## 1. Bối Cảnh & Mô Tả

Xây dựng **backend server cho game multiplayer real-time** (ví dụ: Battle Royale 2D, top-down shooter, hoặc MOBA-lite). Không phải build game client — chỉ build **authoritative game server** xử lý:

- **Game state synchronization** giữa 100 players trong cùng 1 match
- **Tick-based game loop** ở 60 ticks/second (16.67ms per tick)
- **Server-side validation** — server là source of truth, chống hack
- **Lag compensation** — player ở xa (100ms+ ping) vẫn có trải nghiệm fair
- **Matchmaking** — ghép players cùng skill level vào cùng room
- **UDP networking** — low-latency, unreliable transport cho real-time data

Đây là domain hoàn toàn khác biệt so với web backend. Game server yêu cầu **deterministic timing**, **spatial algorithms**, và **UDP protocol design** — những thứ ít backend engineer chạm tới.

---

## 2. Chỉ Số Chịu Tải (SLAs)

| Metric | Target |
|---|---|
| **Players per Match** | 100 (Battle Royale) hoặc 10 (MOBA) |
| **Concurrent Matches** | 10,000 matches per server cluster |
| **Tick Rate** | 60 ticks/second (16.67ms per tick) |
| **Tick Budget** | ≤ 10ms processing per tick (6.67ms slack) |
| **Network Send Rate** | 20 updates/second to each client (every 3rd tick) |
| **p99 Server Processing** | ≤ 5ms per tick |
| **Client-to-Server Latency** | Handle up to 200ms one-way |
| **Matchmaking Time** | ≤ 30 giây cho casual, ≤ 2 phút cho ranked |
| **Match Duration** | 10 — 30 phút |
| **State Snapshot Size** | ≤ 2KB per player (compressed) |

---

## 3. Tech Stack

| Layer | Technology | Lý Do |
|---|---|---|
| **Language** | Go 1.23+ | Goroutine-per-match, precise timer control, GC tuning |
| **Transport (Game)** | UDP (custom reliable protocol) | Low latency, no head-of-line blocking |
| **Transport (Meta)** | TCP/WebSocket + gRPC | Lobby, matchmaking, chat (reliability > latency) |
| **Serialization** | FlatBuffers (hoặc custom binary) | Zero-copy deserialization, smaller than Protobuf |
| **Matchmaking Store** | Redis Sorted Set | Score-based player matching, O(log N) operations |
| **Player Profile DB** | PostgreSQL 16 | Player stats, match history, rankings |
| **Match Replay Store** | MinIO (S3) | Store match snapshots for replay/anti-cheat |
| **Session Store** | Redis | Player session, current match mapping |
| **Monitoring** | Prometheus + Grafana | Tick duration histogram, player count, match stats |
| **Orchestration** | Agones (K8s game server management) | Auto-scaling game server pods |
| **Anti-Cheat** | Custom Go rule engine | Server-side validation, movement speed check |

---

## 4. Kiến Trúc Hệ Thống

### 4.1 High-Level Architecture

```
┌──────────┐  ┌──────────┐  ┌──────────┐
│  Game    │  │  Game    │  │  Game    │
│ Client 1 │  │ Client 2 │  │ Client N │
└────┬─────┘  └────┬─────┘  └────┬─────┘
     │UDP          │UDP          │UDP (game state)
     │TCP          │TCP          │TCP  (lobby/chat)
     └─────────────┼─────────────┘
                   │
          ┌────────▼────────┐
          │   Edge Router   │──── UDP: route by match_id
          │   (L4 LB)       │──── TCP: route by session
          └────────┬────────┘
                   │
     ┌─────────────┼──────────────┐
     │             │              │
┌────▼─────┐ ┌────▼─────┐  ┌────▼─────┐
│  Game    │ │  Game    │  │  Game    │
│ Server 1 │ │ Server 2 │  │ Server 3 │
│(50 match)│ │(50 match)│  │(50 match)│
└────┬─────┘ └────┬─────┘  └────┬─────┘
     │            │              │
     └────────────┼──────────────┘
                  │
    ┌─────────────┼─────────────────────┐
    │             │                     │
┌───▼────┐  ┌────▼─────┐  ┌────────┐   │
│ Match  │  │  Player  │  │ Redis  │   │
│ making │  │ Profile  │  │(Session│   │
│Service │  │  Service │  │ +Match)│   │
│(gRPC)  │  │  (gRPC)  │  │        │   │
└───┬────┘  └────┬─────┘  └────────┘   │
    │            │                      │
┌───▼────┐  ┌────▼─────┐  ┌────────┐   │
│ Redis  │  │PostgreSQL│  │ MinIO  │   │
│(Queue) │  │(Profiles)│  │(Replay)│   │
└────────┘  └──────────┘  └────────┘   │
                                        │
    ┌───────────────────────────────────┘
    │
┌───▼──────────┐
│    Agones    │──── Game Server Lifecycle Management
│  (on K8s)    │──── Auto-scale based on player demand
└──────────────┘


Game Server Internal Architecture:
┌──────────────────────────────────────────────┐
│              Game Server Process              │
│                                               │
│  ┌─────────────────────────────────────────┐  │
│  │          Match Manager                   │  │
│  │  ┌───────┐ ┌───────┐ ┌───────┐         │  │
│  │  │Match 1│ │Match 2│ │Match N│  (≤50)  │  │
│  │  │       │ │       │ │       │         │  │
│  │  │┌─────┐│ │┌─────┐│ │┌─────┐│         │  │
│  │  ││Game ││ ││Game ││ ││Game ││         │  │
│  │  ││Loop ││ ││Loop ││ ││Loop ││         │  │
│  │  │└─────┘│ │└─────┘│ │└─────┘│         │  │
│  │  └───────┘ └───────┘ └───────┘         │  │
│  └─────────────────────────────────────────┘  │
│                                               │
│  ┌──────────┐  ┌──────────┐  ┌────────────┐  │
│  │ UDP Net  │  │ TCP Net  │  │ Anti-Cheat │  │
│  │ Manager  │  │ Manager  │  │  Engine    │  │
│  └──────────┘  └──────────┘  └────────────┘  │
└──────────────────────────────────────────────┘
```

### 4.2 Data Flow

```
=== Matchmaking Flow (TCP) ===

1. [Client] ──TCP──▶ [Lobby Service]: JoinQueue(player_id, mode, rank)
2. [Matchmaking Service]:
   a. Redis ZADD matchmaking_queue:{mode} {mmr_score} {player_id}
   b. Matcher goroutine (runs every 1s):
      - ZRANGEBYSCORE: find players within MMR range ±200
      - If enough players found (10 for MOBA, 100 for BR):
        - Create match_id
        - Assign to Game Server (least loaded, via Agones allocation)
        - Notify all matched players: {match_id, server_address, auth_token}
3. [Client] ──UDP──▶ [Game Server]: Connect(match_id, auth_token)
4. [Game Server]: Authenticate → Add player to match → Wait for all players → Start

=== Game Loop (Server-Authoritative, 60Hz) ===

Every 16.67ms (1 tick):
┌─────────────────────────────────────────────────────┐
│ 1. INPUT PHASE (≤ 2ms)                              │
│    - Dequeue all player inputs received since last   │
│      tick from UDP receive buffer                    │
│    - Input: {player_id, tick_number, actions:        │
│             [MOVE_UP, SHOOT, USE_ABILITY]}           │
│    - Validate inputs: speed hack check, cooldown     │
│      check                                           │
│                                                      │
│ 2. SIMULATION PHASE (≤ 5ms)                         │
│    - Apply validated inputs to game state             │
│    - Physics: movement, collision detection           │
│    - Combat: damage calculation, hit detection        │
│    - Ability: cooldown management, effect application │
│    - Zone: shrink play area (Battle Royale)          │
│    - AI: NPC behavior (if any)                       │
│                                                      │
│ 3. OUTPUT PHASE (≤ 3ms)                             │
│    - Build state snapshot (delta from last sent)     │
│    - Every 3rd tick (20Hz send rate):                │
│      For each player:                                │
│        - Interest management: only send entities     │
│          within player's view radius                 │
│        - Serialize snapshot → FlatBuffer             │
│        - UDP send to player                          │
│    - Record tick for replay                          │
│                                                      │
│ Total budget: ≤ 10ms, slack: 6.67ms                 │
└─────────────────────────────────────────────────────┘

=== Network Protocol (UDP) ===

Client → Server (Input Packet):
┌────────┬────────┬──────────┬───────────────┐
│ SeqNum │ AckNum │ TickNum  │ Input Actions │
│ 2 byte │ 2 byte │ 4 byte  │ N bytes       │
└────────┴────────┴──────────┴───────────────┘

Server → Client (State Packet):
┌────────┬────────┬──────────┬───────────────────────┐
│ SeqNum │ AckNum │ TickNum  │ Entity State Deltas   │
│ 2 byte │ 2 byte │ 4 byte  │ N bytes (FlatBuffer)  │
└────────┴────────┴──────────┴───────────────────────┘

Reliability Layer (on top of UDP):
- Sequence numbers for ordering
- ACK bitmap for selective acknowledgment
- Retransmit critical packets (player death, match end)
- No retransmit for position updates (stale data useless)

=== Lag Compensation ===

1. Server maintains history buffer: last 20 ticks of game state
2. When player shoots (at tick T, but server receives at tick T+6 due to 100ms ping):
   a. Server rewinds game state to tick T (when player actually aimed)
   b. Perform hit detection on rewound state
   c. If hit: apply damage on current state (tick T+6)
   d. This makes high-latency players feel responsive
3. Maximum rewind: 200ms (12 ticks). Beyond → rejected (too laggy)
```

### 4.3 Microservices / Components Breakdown

| Component | Responsibility |
|---|---|
| **Game Server** | Match lifecycle, game loop, state management, UDP networking |
| **Match Manager** | Create/destroy matches, manage goroutines per match |
| **Game Loop Engine** | Fixed-timestep loop, input processing, simulation, output |
| **Physics Engine** | Movement, collision detection (AABB/circle), spatial hashing |
| **Network Manager** | UDP socket, reliable layer, serialization, send/receive queues |
| **Lag Compensator** | State history buffer, rewind, hit detection on past state |
| **Anti-Cheat Engine** | Server-side validation, speed/teleport detection |
| **Matchmaking Service** | Queue management, MMR-based matching, server allocation |
| **Lobby Service** | TCP/WebSocket, party system, chat, ready-up |
| **Player Profile Service** | Stats, rankings, match history |
| **Replay Service** | Record tick snapshots, store to S3, playback |

---

## 5. Core Golang Challenges

### Challenge 1: Deterministic Fixed-Timestep Game Loop — Precise Timer ở 60Hz

**Vấn đề:** Game loop phải chạy **chính xác 60 lần/giây** (16.67ms interval). Go's `time.Ticker` không đủ chính xác cho gaming (jitter ± 1-2ms). GC pause có thể gây frame skip. Mỗi match là 1 goroutine chạy game loop — 50 matches = 50 game loops cạnh tranh CPU.

**Yêu cầu kỹ thuật:**
- **Fixed-timestep loop pattern:**
  ```
  accumulator := 0
  lastTime := time.Now()
  for {
      currentTime := time.Now()
      frameTime := currentTime.Sub(lastTime)
      lastTime = currentTime
      accumulator += frameTime
      
      for accumulator >= TICK_DURATION {
          update(TICK_DURATION)  // deterministic step
          accumulator -= TICK_DURATION
      }
      
      sleepRemaining()  // yield CPU
  }
  ```
- **High-resolution timer:** `time.Now()` dùng `clock_gettime(CLOCK_MONOTONIC)` — OK cho Go
- **GC mitigation:**
  - `GOGC=off` hoặc `GOGC=1600` (rất ít GC)
  - `GOMEMLIMIT` để control memory
  - Pre-allocate tất cả game objects, zero allocation trong game loop
  - `sync.Pool` cho network buffers
  - **Audit:** `go build -gcflags="-m"` → verify zero escapes trong hot loop
- **CPU scheduling:**
  - `runtime.LockOSThread()` cho game loop goroutine (pin to OS thread)
  - `GOMAXPROCS` = physical cores (avoid hyperthreading context switches)
- **Tick budget monitoring:**
  - Measure mỗi tick duration, alert nếu > 10ms
  - Adaptive quality: nếu overloaded → giảm physics fidelity

**Kỹ năng Go cần dùng:** `time.Now()`, `runtime.LockOSThread()`, `GOGC`/`GOMEMLIMIT`, escape analysis, `sync.Pool`, `runtime.MemStats`, CPU profiling, benchmark

---

### Challenge 2: UDP Networking — Custom Reliable Protocol trên Unreliable Transport

**Vấn đề:** TCP có head-of-line blocking — 1 lost packet blocks tất cả subsequent packets. Không chấp nhận được cho real-time game. Phải dùng UDP nhưng cần selective reliability: position updates không cần retransmit (stale), nhưng "player killed" event phải reliable.

**Yêu cầu kỹ thuật:**
- **UDP socket management:**
  - Single `net.UDPConn` per game server (không phải per player)
  - `ReadFromUDP` / `WriteToUDP` — demultiplex by source address
  - Receive buffer: goroutine pool reading from UDP socket → dispatch to match
- **Custom reliable layer (on top of UDP):**
  - Sequence number: 16-bit wrapping counter per connection
  - ACK: bitfield — ACK latest + 32 previous packets
  - Channel system:
    - Channel 0: Unreliable (position updates, fire-and-forget)
    - Channel 1: Reliable-ordered (game events: kill, item pickup)
    - Channel 2: Reliable-unordered (chat messages)
  - Retransmission: only for reliable channels, exponential backoff
  - Fragmentation: split large packets (> MTU 1200 bytes) into fragments
- **Serialization:**
  - FlatBuffers cho zero-copy deserialization
  - Delta compression: chỉ gửi thay đổi so với last acknowledged state
  - Bit packing: boolean fields packed into bits, not bytes
- **Bandwidth management:**
  - Per-player send budget: ≤ 64KB/s
  - Priority queue: critical events > state updates > cosmetic
  - Packet coalescing: batch multiple messages into 1 UDP packet

**Kỹ năng Go cần dùng:** `net.UDPConn`, `binary.Read`/`binary.Write`, custom packet framing, `sync.Pool` cho packet buffers, goroutine-per-match networking, `encoding/binary` (little-endian), FlatBuffers Go API

---

### Challenge 3: Spatial Hashing & Interest Management — Efficient O(1) Collision + View Culling

**Vấn đề:** 100 players trong map. Naive collision detection: O(N²) = 10,000 checks per tick. Mỗi tick chỉ có 5ms budget cho simulation. Đồng thời, không cần gửi state của player ở cách 2000m — **interest management** giảm bandwidth.

**Yêu cầu kỹ thuật:**
- **Spatial Hash Grid:**
  - Chia map thành grid cells (ví dụ: 100x100 units per cell)
  - Hash: `cell_x = floor(x / cell_size)`, `cell_y = floor(y / cell_size)`
  - Mỗi cell chứa list entity IDs
  - Collision check: chỉ check entities trong cùng cell + 8 adjacent cells
  - Complexity: O(1) average per entity (với uniform distribution)
- **Entity Component System (ECS):**
  - Data-oriented design: components stored in contiguous arrays (cache-friendly)
  - Position component: `[]Vec2` — iterate linearly, CPU cache loves this
  - Avoid pointer chasing: no `*Entity` with nested `*Component`
  - Systems operate on component arrays: `MovementSystem(positions []Vec2, velocities []Vec2)`
- **Interest management:**
  - Mỗi player có "Area of Interest" (AOI): circular region, radius 500 units
  - Grid-based AOI: player subscribe vào cells within AOI
  - On player move: update cell subscription (enter/exit cells)
  - State broadcast: chỉ gửi entities trong subscribed cells
- **Optimization:**
  - Pre-allocate grid: fixed-size array, no map lookup
  - Entity pool: reuse entity slots (generational index pattern)
  - Avoid `map[int][]int` — use flat arrays with inline linked lists

**Kỹ năng Go cần dùng:** Custom data structures (spatial hash, ECS), array-of-structs vs struct-of-arrays, `unsafe.Pointer` (optional), memory layout optimization, fixed-size arrays, generational index pattern, benchmarking data structure choices

---

## 6. Milestones

### Milestone 1: Game Loop + UDP Networking (Tuần 1-3)

- Fixed-timestep game loop engine (60Hz)
- UDP socket: single socket, read/write goroutines
- Custom reliable protocol: sequence numbers, ACK bitfield
- Channel system: unreliable + reliable-ordered
- Simple game: 2 players move on 2D plane, position sync
- **Benchmark:** Tick consistency (jitter histogram), network round-trip time
- **Profile:** Zero allocations per tick

### Milestone 2: Game Simulation + Spatial Systems (Tuần 4-6)

- Spatial hash grid implementation
- Collision detection: AABB + circle colliders
- ECS-style entity management: Position, Velocity, Health, Weapon components
- Movement system: apply input, velocity, collision response
- Combat system: projectile, hit detection, damage
- Interest management: AOI-based state filtering
- **Test:** 100 bots moving randomly, verify no collision detection misses
- **Benchmark:** Simulation cost per tick with 100 entities

### Milestone 3: Lag Compensation + Anti-Cheat (Tuần 7-8)

- State history buffer: store last 20 ticks
- Rewind system: reconstruct past state for hit detection
- Input validation: speed check, teleport detection, cooldown enforcement
- Delta compression: send only changed state per entity
- **Test:** Simulate 100ms latency, verify lag compensation accuracy
- Replay recording: save tick snapshots to file

### Milestone 4: Matchmaking + Production (Tuần 9-10)

- Matchmaking service: Redis sorted set, MMR-based matching
- Lobby service: WebSocket, party system, ready-up
- Agones integration: game server lifecycle on Kubernetes
- Match result reporting → Player profile update
- Prometheus metrics: tick duration, player count, match stats
- **Deliverable:** Demo match: connect 10 bot clients, play automated match, view replay

---

## 7. Điểm Nổi Bật Cho Portfolio

- **Unique domain:** Hầu hết backend engineers chưa từng làm game server — tạo differentiation cực mạnh
- **Systems programming:** UDP, binary protocol, memory layout, GC tuning
- **Algorithm knowledge:** Spatial hashing, ECS, lag compensation
- **Real-time constraints:** Fixed-timestep, deterministic simulation

---

> **Ghi chú:** Game server engineering relevant cho VNG (PUBG Mobile backend), Garena (Free Fire), và các studio game Việt Nam. Pattern này cũng applicable cho real-time simulation (digital twin, autonomous vehicle simulation).
