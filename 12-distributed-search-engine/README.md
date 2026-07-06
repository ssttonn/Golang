# 🏗️ Dự Án 12: Distributed Full-Text Search Engine — "GoSearch"

## Domain: Search / Information Retrieval — Search Infrastructure

---

## 1. Bối Cảnh & Mô Tả

Xây dựng một **Distributed Full-Text Search Engine** từ scratch, tương tự **Elasticsearch core**, **Bleve**, hoặc **Meilisearch**. Hệ thống phải:

- **Index** millions of documents với full-text search capability
- **Query** với sub-100ms latency sử dụng inverted index
- **Distributed** — shard documents across multiple nodes, scatter-gather queries
- **Near Real-time (NRT)** — documents searchable within 1 giây sau indexing
- **Relevance Ranking** — BM25 scoring, term frequency-inverse document frequency
- **Support** boolean queries, phrase queries, fuzzy matching, faceted search

Đây là dự án đòi hỏi kiến thức sâu về **data structures** (inverted index, skip list, FST), **information retrieval** theory (BM25, TF-IDF), và **distributed query execution** (scatter-gather).

---

## 2. Chỉ Số Chịu Tải (SLAs)

| Metric | Target |
|---|---|
| **Total Documents** | 100,000,000 (100M) documents |
| **Document Size** | Average 2KB text |
| **Index Size** | ~50GB total index (across shards) |
| **Index Throughput** | 10,000 documents/second |
| **Search QPS** | 5,000 queries/second |
| **p50 Search Latency** | ≤ 20ms |
| **p99 Search Latency** | ≤ 100ms |
| **NRT Delay** | ≤ 1 giây (index → searchable) |
| **Shards** | 10 primary shards, 1 replica per shard |
| **Nodes** | 5 data nodes |
| **Availability** | 99.9% |

---

## 3. Tech Stack

| Layer | Technology | Lý Do |
|---|---|---|
| **Language** | Go 1.23+ | Efficient memory management, concurrent indexing/searching |
| **Storage** | Custom segment files (mmap) | Memory-mapped inverted index segments |
| **Coordination** | etcd 3.5 | Cluster membership, shard assignment, leader election |
| **API** | REST (Elasticsearch-compatible subset) + gRPC (internal) | REST cho compatibility, gRPC cho inter-node communication |
| **Text Analysis** | Custom Go analyzers (tokenizer, stemmer, stop words) | Vietnamese + English text processing |
| **Compression** | Roaring Bitmaps + Variable-byte encoding | Compact posting lists |
| **Replication** | Segment file transfer + WAL replay | Shard replication cho fault tolerance |
| **Monitoring** | Prometheus + Grafana | Index size, query latency, segment count |
| **Testing** | Go testing + custom benchmark suite | Relevance testing, performance testing |

---

## 4. Kiến Trúc Hệ Thống

### 4.1 High-Level Architecture

```
┌──────────┐  ┌──────────┐  ┌──────────┐
│  Client  │  │  Client  │  │  Client  │
│  (REST)  │  │  (REST)  │  │  (SDK)   │
└────┬─────┘  └────┬─────┘  └────┬─────┘
     │             │              │
     └─────────────┼──────────────┘
                   │
          ┌────────▼────────┐
          │  Coordinator    │   (any node can be coordinator)
          │  Node           │
          └────────┬────────┘
                   │
     ┌─────────────┼──────────────┐
     │  Scatter    │   Gather     │
     │             │              │
┌────▼─────┐ ┌────▼─────┐  ┌────▼─────┐
│ Data     │ │ Data     │  │ Data     │
│ Node 1   │ │ Node 2   │  │ Node 3   │
│          │ │          │  │          │
│ Shard 0  │ │ Shard 1  │  │ Shard 2  │
│ Shard 3  │ │ Shard 4  │  │ Shard 0R │ (R = Replica)
│ Shard 1R │ │ Shard 2R │  │ Shard 3R │
└──────────┘ └──────────┘  └──────────┘
                   │
          ┌────────▼────────┐
          │      etcd       │
          │  (Coordination) │
          └─────────────────┘


Data Node Internal Architecture:
┌──────────────────────────────────────────────────────────┐
│                      Data Node                            │
│                                                           │
│  ┌─────────────────────────────────────────────────────┐  │
│  │                 Shard Manager                        │  │
│  │  ┌─────────────────────────────────────────┐        │  │
│  │  │            Shard (Index)                 │        │  │
│  │  │                                          │        │  │
│  │  │  ┌──────────────────────────────────┐   │        │  │
│  │  │  │        Index Writer               │   │        │  │
│  │  │  │  ┌────────────┐                   │   │        │  │
│  │  │  │  │ In-Memory  │  (current segment │   │        │  │
│  │  │  │  │ Buffer     │   being built)    │   │        │  │
│  │  │  │  └──────┬─────┘                   │   │        │  │
│  │  │  │         │ flush                   │   │        │  │
│  │  │  │  ┌──────▼─────┐                   │   │        │  │
│  │  │  │  │ Segment 0  │  (immutable)      │   │        │  │
│  │  │  │  │ Segment 1  │  (immutable)      │   │        │  │
│  │  │  │  │ Segment 2  │  (immutable)      │   │        │  │
│  │  │  │  └────────────┘                   │   │        │  │
│  │  │  └──────────────────────────────────┘   │        │  │
│  │  │                                          │        │  │
│  │  │  ┌──────────────────────────────────┐   │        │  │
│  │  │  │        Index Searcher             │   │        │  │
│  │  │  │  Search across all segments       │   │        │  │
│  │  │  │  Merge results                    │   │        │  │
│  │  │  └──────────────────────────────────┘   │        │  │
│  │  └─────────────────────────────────────────┘        │  │
│  └─────────────────────────────────────────────────────┘  │
│                                                           │
│  ┌──────────────┐  ┌──────────────┐  ┌────────────────┐  │
│  │ Text Analyzer│  │ Segment      │  │  Replication   │  │
│  │ Pipeline     │  │ Merger       │  │  Manager       │  │
│  └──────────────┘  └──────────────┘  └────────────────┘  │
└──────────────────────────────────────────────────────────┘
```

### 4.2 Data Flow

```
=== Document Indexing Flow ===

1. [Client] ──POST /index/{index_name}/_doc──▶ [Coordinator Node]
   Body: {"title": "Golang concurrency patterns", "body": "Goroutines and channels...", "tags": ["golang", "concurrency"]}

2. [Coordinator]:
   a. Determine target shard: shard_id = hash(doc_id) % num_shards
   b. Route to Data Node hosting primary shard
   c. gRPC call → DataNode.Index(shard_id, document)

3. [Data Node — Index Writer]:
   a. ── Text Analysis Pipeline ──
      Input: "Golang concurrency patterns"
      
      Step 1: Tokenizer (whitespace + punctuation split)
      → ["Golang", "concurrency", "patterns"]
      
      Step 2: Lowercase filter
      → ["golang", "concurrency", "patterns"]
      
      Step 3: Stop word removal (optional)
      → ["golang", "concurrency", "patterns"] (no stop words here)
      
      Step 4: Stemmer (Porter stemmer)
      → ["golang", "concurr", "pattern"]
   
   b. ── In-Memory Buffer (Write to RAM) ──
      Inverted Index (in-memory):
      "golang"    → [doc_42]
      "concurr"   → [doc_42]
      "pattern"   → [doc_42]
      
      Forward Index (in-memory):
      doc_42 → {title: "...", body: "...", _source: original_json}
      
      Term Statistics:
      "golang" in doc_42: term_freq=1, positions=[0]
   
   c. ── WAL (Write-Ahead Log) ──
      Append operation to WAL (crash recovery)
   
   d. ── Flush to Segment (khi buffer full HOẶC mỗi 1 giây) ──
      Serialize in-memory index → immutable segment file on disk:
      
      segment_0001.idx:
      ┌─────────────────────────────────────────────┐
      │ Header: magic, version, doc_count, term_count│
      ├─────────────────────────────────────────────┤
      │ Term Dictionary (FST or sorted array)        │
      │   "concurr" → offset: 1024                   │
      │   "golang"  → offset: 2048                   │
      │   "pattern" → offset: 3072                   │
      ├─────────────────────────────────────────────┤
      │ Posting Lists (variable-byte encoded)        │
      │   @1024: [doc_42, doc_87, doc_123]           │
      │   @2048: [doc_42, doc_55]                    │
      │   @3072: [doc_42, doc_87, doc_200]           │
      ├─────────────────────────────────────────────┤
      │ Stored Fields (compressed, per document)     │
      │   doc_42: {title: "...", body: "..."}        │
      ├─────────────────────────────────────────────┤
      │ Term Vectors (positions, offsets)             │
      │ Doc Values (for sorting/aggregation)         │
      └─────────────────────────────────────────────┘
   
   e. ── NRT: New segment immediately available for search ──

4. [Replication]:
   a. Forward WAL entries to replica shard on another node
   b. Replica applies same operations → eventually consistent

=== Search Query Flow ===

1. [Client] ──GET /index/{index_name}/_search──▶ [Coordinator]
   Query: {"query": {"bool": {"must": [{"match": {"body": "golang channels"}}], "filter": [{"term": {"tags": "concurrency"}}]}}}

2. [Coordinator] — Scatter Phase:
   a. Parse query → Query AST (Abstract Syntax Tree)
   b. Fan-out: gRPC call to ALL shard primaries (or replicas) in parallel
   c. context.WithTimeout(ctx, 100ms)

3. [Data Node — Index Searcher] per shard:
   a. ── Query Parsing ──
      "golang channels" → BoolQuery(Must: [TermQuery("golang"), TermQuery("channel")])
      (text analysis applied to query terms too)
   
   b. ── Term Dictionary Lookup ──
      Binary search in sorted term dictionary → find posting list offset
      FST (Finite State Transducer) cho prefix/fuzzy matching
   
   c. ── Posting List Intersection ──
      BoolQuery Must: intersect posting lists
      "golang":  [doc_42, doc_55, doc_87, doc_123, doc_200]
      "channel": [doc_42, doc_87, doc_300]
      Intersection: [doc_42, doc_87]
      
      Algorithm: zipper merge (advance smaller pointer)
      Optimization: skip list on posting lists → skip ahead
   
   d. ── Scoring (BM25) ──
      For each matching doc:
      score = Σ (IDF(term) × (tf × (k1+1)) / (tf + k1 × (1-b+b×(dl/avgdl))))
      
      Where:
      - tf = term frequency in document
      - IDF = log((N - df + 0.5) / (df + 0.5))  (inverse document frequency)
      - dl = document length, avgdl = average doc length
      - k1 = 1.2, b = 0.75 (tuning parameters)
   
   e. ── Top-K Selection ──
      Priority queue (min-heap): keep top 10 results by score
      Return: [{doc_id: 42, score: 3.45}, {doc_id: 87, score: 2.11}]

4. [Coordinator] — Gather Phase:
   a. Receive results from all shards
   b. Merge: global top-K from all shard-local top-Ks (merge sort by score)
   c. Fetch stored fields: ask relevant shards for document content
   d. Build response: {hits: [{_id: 42, _score: 3.45, _source: {...}}, ...]}

5. Return to client

=== Segment Merge (Background) ===

1. [Segment Merger] periodically:
   a. Select segments to merge (tiered merge policy):
      - Many small segments → merge into larger segment
      - Similar-sized segments preferred
   b. Read all posting lists from selected segments
   c. Merge posting lists (union + dedup)
   d. Apply deletions (documents marked as deleted)
   e. Write new merged segment
   f. Atomic swap: replace old segments with new merged segment
   g. Delete old segment files
   
   This is analogous to LSM-tree compaction!
```

### 4.3 Components

| Component | Responsibility |
|---|---|
| **Coordinator** | Query routing, scatter-gather, result merging |
| **Shard Manager** | Shard lifecycle, primary/replica assignment |
| **Index Writer** | In-memory buffer, WAL, flush to segment |
| **Index Searcher** | Term lookup, posting list operations, scoring |
| **Text Analyzer** | Tokenization, filtering, stemming pipeline |
| **Segment** | Immutable on-disk index unit, mmap-based access |
| **Segment Merger** | Background merge, compaction, deletion cleanup |
| **Term Dictionary** | Sorted term → posting list offset mapping |
| **Posting List** | Compressed document ID lists per term |
| **BM25 Scorer** | Relevance scoring algorithm |
| **Cluster Manager** | Node membership, shard allocation via etcd |
| **Replication Manager** | WAL-based async replication to replica shards |

---

## 5. Core Golang Challenges

### Challenge 1: Memory-Mapped Segment Files — mmap cho Zero-Copy Index Access

**Vấn đề:** Index segments có thể lớn hàng GB. Load toàn bộ vào RAM = OOM. Read từ disk mỗi query = quá chậm. Cần **memory-mapped I/O** — OS tự manage page cache, chỉ load pages thực sự được access.

**Yêu cầu kỹ thuật:**
- **mmap implementation:**
  - `syscall.Mmap(fd, 0, fileSize, syscall.PROT_READ, syscall.MAP_SHARED)`
  - Return `[]byte` — access segment data trực tiếp qua byte slice
  - OS handles page faults: khi access unmapped page → OS loads from disk → transparent
- **Segment file format:**
  - Fixed header: metadata, offsets to sections
  - Term dictionary section: sorted terms, binary search
  - Posting list section: variable-byte encoded doc IDs
  - Stored fields section: compressed document content
  - Access via mmap: `termDictOffset := binary.LittleEndian.Uint64(mmapData[16:24])`
- **Challenges:**
  - `[]byte` from mmap must NOT escape to heap (GC doesn't manage mmap memory)
  - `unsafe.Pointer` + `unsafe.Slice` cho zero-copy struct access trên mmap data
  - Segment close: `syscall.Munmap(data)` — phải đảm bảo không còn reference
  - Concurrent readers: mmap is read-only, inherently safe cho concurrent access
- **Page fault optimization:**
  - `madvise(MADV_SEQUENTIAL)` cho segment merge (sequential read)
  - `madvise(MADV_RANDOM)` cho search queries (random access)
  - Pre-fault hot pages on segment open: `madvise(MADV_WILLNEED)`

**Kỹ năng Go cần dùng:** `syscall.Mmap`, `syscall.Munmap`, `syscall.Madvise`, `unsafe.Pointer`, `unsafe.Slice`, `encoding/binary`, `runtime.SetFinalizer` (cho cleanup), memory management awareness

---

### Challenge 2: Posting List Compression + Intersection — Efficient Set Operations

**Vấn đề:** Posting list cho common term ("the") có thể chứa millions of doc IDs. Storing raw `[]int32` = hàng MB per term. Intersection of 2 posting lists phải nhanh (< 1ms). Cần compression mà vẫn cho phép efficient iteration và skipping.

**Yêu cầu kỹ thuật:**
- **Variable-Byte (VByte) encoding:**
  - Store delta-encoded doc IDs: [10, 15, 23, 30] → deltas [10, 5, 8, 7]
  - VByte: small deltas = 1 byte, large deltas = 2+ bytes
  - Compression ratio: ~4x cho typical posting lists
- **Roaring Bitmaps** (alternative/complement):
  - Hybrid: sparse ranges use sorted arrays, dense ranges use bitmaps
  - Library: `RoaringBitmap/roaring` Go package
  - Pro: O(1) intersection for dense ranges. Con: overhead for sparse
- **Posting list intersection algorithms:**
  - **Zipper merge:** Two pointers advancing through sorted lists — O(N+M)
  - **Skip pointers:** Every K-th element has skip pointer → skip ahead when searching — O(N log M)
  - **Galloping search:** When one list much shorter → binary search in longer list — O(N log M)
  - Choose algorithm based on size ratio of lists
- **Block-based decoding:**
  - Decode posting list in blocks of 128 doc IDs
  - SIMD-friendly (though Go doesn't have native SIMD, can use assembly)
  - Cache-friendly: process 128 IDs at a time
- **Boolean query execution:**
  - AND (intersection): zipper merge / skip
  - OR (union): priority queue merge
  - NOT: iterate main list, skip entries in exclusion list
  - Nested: build query execution tree, lazy evaluation

**Kỹ năng Go cần dùng:** Bitwise operations, `encoding/binary` (varint), custom iterator pattern, `container/heap` cho merge, algorithm selection based on heuristics, benchmark-driven optimization

---

### Challenge 3: Distributed Scatter-Gather — Parallel Query Execution Across Shards

**Vấn đề:** Search query phải fan-out tới 10 shards, mỗi shard return local top-K, coordinator merge thành global top-K. Nếu 1 shard chậm → entire query bị chậm. Cần partial results, timeout handling, và efficient merge.

**Yêu cầu kỹ thuật:**
- **Scatter phase:**
  - gRPC fan-out tới all shard nodes in parallel
  - `errgroup.Group` với `context.WithTimeout`
  - Each shard returns: `{hits: [{doc_id, score}], total_hits, max_score}`
- **Gather phase — Global Top-K merge:**
  - Priority queue (max-heap): merge sorted results from N shards
  - K = requested result size (default 10)
  - Complexity: O(K × log N) where N = number of shards
- **Partial results on timeout:**
  - Nếu shard timeout (>100ms) → proceed với results từ responsive shards
  - Response includes: `{_shards: {total: 10, successful: 9, failed: 1}}`
  - Client decides: acceptable or retry
- **Two-phase fetch:**
  - Phase 1 (Query): scatter → each shard returns doc IDs + scores only (small payload)
  - Phase 2 (Fetch): ask relevant shards for full document content (only top-K docs)
  - Avoids transferring full documents from all shards
- **Query caching:**
  - Identical queries within short window → return cached results
  - Cache key: hash(query + shard_id + segment_generation)
  - LRU cache per node, invalidate on new segment flush
- **Adaptive shard routing:**
  - Prefer replica with lower latency
  - Round-robin across primary + replicas
  - Avoid shard that recently timed out

**Kỹ năng Go cần dùng:** `errgroup.Group`, `context.WithTimeout`, `container/heap` cho merge, gRPC streaming (optional, cho large result sets), `sync.Map` cho query cache, channel patterns cho partial results

---

## 6. Milestones

### Milestone 1: Single-Node Index + Search (Tuần 1-4)

- Text analyzer: tokenizer, lowercase, stop words, stemmer
- In-memory inverted index: term → posting list ([]int)
- Index writer: add document, build in-memory index
- Flush to disk: segment file format (custom binary)
- mmap-based segment reader
- Basic search: single term query, boolean AND/OR
- BM25 scoring
- **Test:** Index 100K documents, search, verify relevance

### Milestone 2: Segment Management + NRT (Tuần 5-6)

- Multi-segment search: search across all segments, merge results
- Near real-time: flush in-memory buffer every 1s → new segment searchable
- WAL: crash recovery for in-memory buffer
- Segment merger: background merge, tiered merge policy
- Document deletion: tombstone → cleaned during merge
- Posting list compression: VByte encoding
- **Benchmark:** Index throughput, search latency with growing index

### Milestone 3: Distributed — Sharding + Scatter-Gather (Tuần 7-9)

- Shard manager: assign shards to nodes (via etcd)
- Coordinator: scatter-gather query execution
- gRPC inter-node communication
- Two-phase query: query phase + fetch phase
- Partial results on shard timeout
- Shard replication: WAL-based async replication
- **Test:** 3-node cluster, 6 shards, verify correct distributed search results

### Milestone 4: Advanced Features + Production (Tuần 10-12)

- Fuzzy search: Levenshtein automaton on term dictionary
- Phrase query: positional index, proximity matching
- Faceted search: doc values, term aggregation
- REST API: Elasticsearch-compatible subset (/_search, /_doc)
- Prometheus metrics: index size, query latency, segment count
- **Deliverable:** Index Wikipedia articles, demo search with relevance ranking

---

## 7. Điểm Nổi Bật Cho Portfolio

- **Data structure mastery:** Inverted index, skip list, FST, posting list compression
- **Information retrieval:** BM25, TF-IDF — academic knowledge applied practically
- **Systems programming:** mmap, custom binary format, segment management
- **Distributed query:** Scatter-gather, partial results, adaptive routing
- **Most impressive project** cho interviews — building a search engine from scratch

---

> **Ghi chú:** Search engine internals relevant cho Cốc Cốc (search engine), Shopee/Tiki (product search), và bất kỳ công ty nào dùng Elasticsearch. Hiểu inverted index giúp bạn tune Elasticsearch performance tốt hơn mọi người.
