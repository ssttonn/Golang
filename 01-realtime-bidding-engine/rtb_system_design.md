# System Design Document: Real-time Bidding (RTB) Engine

## 1. Tổng quan & Mục tiêu hệ thống (Overview & SLAs)

Hệ thống Real-time Bidding (RTB) Engine đóng vai trò cốt lõi trong nền tảng Programmatic Advertising. Nhiệm vụ của hệ thống là tiếp nhận **Bid Request** từ Ad Exchange, đánh giá các chiến dịch quảng cáo (Campaigns), dự đoán tỷ lệ click (CTR), và đưa ra quyết định đấu giá (Bid Response) với độ trễ cực thấp.

> [!IMPORTANT]
> **Cam kết chất lượng dịch vụ (SLAs):**
> - **Lưu lượng:** 500,000 RPS (Peak)
> - **Độ trễ:** p50 <= 10ms, p99 <= 50ms, Hard Timeout <= 100ms
> - **Sản lượng dữ liệu:** ~50 tỷ request/ngày (tương đương 500GB log)
> - **Tính sẵn sàng:** 99.95%

---

## 2. Kiến trúc tổng thể (High-level Architecture)

Để đáp ứng SLA khắt khe về độ trễ, hệ thống áp dụng mô hình **Hybrid (Macro-service)**. Kiến trúc chia làm 2 vùng chính: **Hot Path** (luồng xử lý trực tiếp yêu cầu hiệu năng tối đa) và **Cold Path** (luồng quản lý/bất đồng bộ xử lý bằng các microservices độc lập).

```mermaid
flowchart TD
    %% Define Subgraphs
    subgraph HotPath [HOT PATH - Data Plane]
        direction TB
        LB[Load Balancer / Nginx]
        Bidder[Core Bidder Service<br/>Go Monolith/Macro-service]
        L1Cache[(L1 Cache<br/>In-memory Rules)]
        ML[Embedded ML<br/>ONNX CGo]
    end

    subgraph ColdPath [COLD PATH - Control Plane]
        direction LR
        CampMgr[Campaign Manager<br/>Microservice]
        BudgetWorker[Budget Reconciler<br/>Worker]
        WinNotifier[Win Notification<br/>Handler]
        UserProfile[User Profile<br/>Ingestor]
    end

    subgraph DataLayer [Data & Cache Layer]
        Redis[(Redis Cluster<br/>Budget & Rules)]
        Scylla[(ScyllaDB<br/>User Profiles)]
        Kafka[[Kafka Cluster<br/>Log Streaming]]
        ClickHouse[(ClickHouse<br/>Analytics)]
    end

    %% Flow connections
    AdEx((Ad Exchange)) -->|HTTP POST /bid| LB
    LB --> Bidder
    
    %% Internal Hot Path
    Bidder <-->|Read| L1Cache
    Bidder <-->|Scoring| ML
    
    %% Bidder to Data
    Bidder <-->|Fetch Budget Slice| Redis
    Bidder <-->|Fetch Profile| Scylla
    Bidder -->|Async Fire & Forget| Kafka
    
    %% Cold Path to Data
    CampMgr -->|Pub/Sub Update| Redis
    BudgetWorker <-->|Sync| Redis
    UserProfile -->|Write| Scylla
    WinNotifier -->|Produce| Kafka
    Kafka -->|Consume| ClickHouse
```

---

## 3. Các thành phần cốt lõi

### 3.1. Hot Path: Core Bidder Service
Đây là "trái tim" của hệ thống, được viết bằng Go và tối ưu hóa tối đa để tránh I/O mạng không cần thiết.
- **Không gọi Microservice đồng bộ:** Tất cả logic lọc (Targeting), tính giá thầu (Pricing), và kiểm tra ngân sách (Budget) được thực thi trong một process duy nhất.
- **Embedded ML:** Thay vì gọi gRPC sang một TensorFlow Serving service, model học máy được chạy trực tiếp trong Go process (thông qua CGo bind với thư viện ONNX Runtime) để loại bỏ hoàn toàn độ trễ mạng.
- **L1 In-memory Cache:** Lưu trữ toàn bộ rules của campaign. Bất kỳ request nào cũng có thể truy xuất rule với độ trễ O(1).

### 3.2. Cold Path: Control Plane Microservices
Quản lý các tác vụ không yêu cầu real-time phản hồi cho Ad Exchange:
- **Campaign Manager:** Quản lý CRUD chiến dịch. Khi có thay đổi, gửi event qua Redis Pub/Sub để các Bidder Pods cập nhật L1 Cache.
- **Budget Reconciler:** Chạy ngầm, đọc dữ liệu chi tiêu thực tế để đồng bộ và cập nhật tổng ngân sách trên Redis.
- **User Profile Ingestor:** Thu thập hành vi user (click, view, conversion) từ các nguồn khác và ghi vào ScyllaDB.
- **Win Notification Handler:** Nơi Ad Exchange gọi đến khi chúng ta thắng thầu. Dịch vụ này xử lý nhẹ nhàng và đẩy event vào Kafka.

---

## 4. Giải pháp Kỹ thuật Chuyên sâu (Technical Deep Dives)

### 4.1. Lock-free In-Memory Cache (Double Buffering)
Việc 500k RPS đọc đồng thời bộ nhớ đệm (L1 Cache) sẽ gây thắt cổ chai nếu dùng `sync.RWMutex`.
- **Giải pháp:** Sử dụng cơ chế **Double Buffering** kết hợp **Atomic Pointer Swapping**.
- **Cách hoạt động:** Dữ liệu Campaign được giữ trong một biến `atomic.Value` trỏ tới một `map` chỉ-đọc (read-only). Khi có bản cập nhật cấu hình, hệ thống sẽ dựng một `map` hoàn toàn mới ở background, sau đó dùng `atomic.Store` để tráo đổi con trỏ sang `map` mới. Hot path không bao giờ bị block.

> [!TIP]
> Cơ chế này đảm bảo tốc độ đọc là tuyệt đối nhanh nhất (bằng tốc độ đọc trực tiếp từ RAM), không có Lock Contention.

### 4.2. Quản lý Concurrency & Graceful Degradation
Thời gian xử lý cho mỗi Bid Request bị giới hạn cứng ở mức 80ms nội bộ.
- Dùng `errgroup.Group` kết hợp `context.WithTimeout(ctx, 80*time.Millisecond)` để song song hóa các I/O task (như gọi ScyllaDB lấy User Profile).
- **Graceful Degradation:** Nếu ScyllaDB phản hồi quá chậm (> 15ms), context riêng của Goroutine đó sẽ bị hủy. Thay vì trả về lỗi toàn cục 500 (gây mất cơ hội đấu thầu), Bidder sẽ fallback về "Anonymous Profile" và tiếp tục tính toán với chiến dịch mặc định.

### 4.3. Phân bổ Ngân sách phi tập trung (Token Bucket / Budget Slice)
Không thể dùng Distributed Lock trên Redis cho mỗi Bid Request vì quá chậm.
- **Giải pháp:** Bidder Pod xin cấp phát một lượng ngân sách cục bộ nhỏ (Ví dụ: 100,000 VNĐ) từ Redis (dùng Redis Lua Script để đảm bảo Atomic).
- **Thực thi Hot Path:** Bidder dùng `atomic.AddInt64` để trừ trực tiếp trên biến local memory. Không tốn chi phí I/O mạng.
- **Cấp phát lại:** Khi ngân sách local gần hết (ví dụ còn 20,000 VNĐ), Pod kích hoạt background worker đi xin thêm 1 chunk ngân sách mới từ Redis.

### 4.4. Tối ưu Zero-Allocation
GC pause là "kẻ thù" lớn nhất của p99 latency.
- Sử dụng `sync.Pool` để tái sử dụng toàn bộ struct `BidRequest`, `BidResponse`, bytes buffer và ML Feature arrays. Bắt buộc phải reset trạng thái trước khi trả object về Pool.
- Loại bỏ `encoding/json` mặc định. Chuyển sang `easyjson` hoặc `jsoniter` để tránh reflection, hoặc dùng Custom Byte Scanner để lấy nhanh các ID quan trọng.

---

## 5. Quyết định Kiến trúc & Đánh đổi (Architecture Decisions & Trade-offs)
Quá trình thiết kế này đã đưa ra các quyết định dứt khoát nhằm bảo vệ chặt chẽ quỹ thời gian xử lý **$\le$ 80ms**:

1. **Zero-Network-Hop nội bộ trên Hot Path thay vì Microservices thuần túy:** 
   Quyết định gộp Bidder, Targeting Rules Cache và ML Model thành một process nguyên khối (Monolith / Macro-service) ở Data Plane. Mặc dù chia nhỏ thành nhiều microservices dễ quản lý hơn, nhưng chi phí trung chuyển mạng nội bộ (1-3ms/hop) sẽ tích lũy và phá hủy p99 latency. Mọi Microservices khác được đẩy xuống luồng chạy nền (Cold Path).
2. **Embedded ML vs gRPC ML Service:** 
   Không gọi gRPC sang dịch vụ TensorFlow Serving rời rạc. ML Inference được thực thi trực tiếp qua **ONNX Runtime (CGo)**, cắt bỏ hoàn toàn rủi ro nghẽn mạng và chi phí Serialize/Deserialize.
3. **Double Buffering vs LRU Cache cục bộ:** 
   Thay vì dùng LRU Cache truyền thống có khóa (`sync.RWMutex`), thiết kế chọn sử dụng Double Buffering (`atomic.Value`). Ở 500k RPS, `RWMutex` sẽ gây hiện tượng *Lock Contention* trầm trọng, còn Double Buffering đảm bảo tốc độ O(1) Lock-free cho mọi thao tác đọc.
4. **Local Budget Slice vs Distributed Lock:** 
   Việc kiểm tra và trừ ngân sách không dùng khóa phân tán trên Redis (quá chậm). Nó được phân bổ theo dạng **Budget Slice/Chunk** về các máy chủ cục bộ và được trừ bằng lệnh cấp thấp của CPU (`atomic.AddInt64`), đánh đổi khả năng bị vung tay quá trán nhẹ (Overspend rất nhỏ) lấy hiệu năng xử lý tính bằng nanosecond.

---

## 6. Data Flow (Luồng xử lý một Bid Request)

1. **Nhận Request:** Ad Exchange gửi POST `/bid` tới Nginx/Load Balancer, sau đó route đến Core Bidder.
2. **Tiền xử lý (Pre-processing):** Lấy struct `BidRequest` từ `sync.Pool`, parse JSON bằng `easyjson`.
3. **Song song hóa (Fan-out):** Khởi chạy Goroutines với context timeout 80ms:
   - Đọc L1 Cache (Rules, Budget Local).
   - Truy xuất ScyllaDB (User Profile).
4. **Lọc chiến dịch (Filtering):** Kết hợp User Profile và Rules, loại bỏ các chiến dịch không thỏa điều kiện hoặc hết tiền.
5. **Đánh giá & Định giá (Scoring & Pricing):** Đưa các chiến dịch vượt qua bộ lọc vào ONNX Engine để dự đoán CTR, sau đó tính toán giá thầu (Second-price auction logic).
6. **Trả kết quả:** Build `BidResponse`, trả về HTTP 200 cho Ad Exchange.
7. **Hậu xử lý (Post-processing):** Gửi event log bất đồng bộ vào lock-free channel. Background worker bốc từ channel ghi theo batch lên Kafka. Trả các struct về lại `sync.Pool`.
