# Architecture

## System flow

```mermaid
flowchart TB
    subgraph INGEST["① Input file ingestion track"]
        A[sample_batch.json<br/>JSON array] --> B[Streaming JsonParser]
        B --> C{Row valid?}
        C -->|no| D[Isolated SKIPPED row error]
        C -->|yes| E{Count ≤ inMemoryPromptCap?}
        E -->|yes| F[InMemoryPromptCatalog]
        E -->|no| G[Spill prompts.ndjson]
        G --> H[SpilledPromptCatalog]
    end

    subgraph ACCEPT["Job acceptance (non-blocking)"]
        I[POST /jobs] --> J[JobId + JobRecord]
        J --> K[Background dispatcher thread]
    end

    subgraph SCATTER["② Scatter / pool segmentation pipeline"]
        K --> L[PromptCatalog.forEachWave]
        L --> M[Wave N: up to executionWaveSize items]
        M --> N[Bounded WorkerPool]
        N --> O[Fixed threads + in-flight Semaphore]
        O --> P[HttpInferenceClient per row]
    end

    subgraph BACKPRESSURE["③ Backpressure throttling layout"]
        P --> Q[TokenBucketRateLimiter]
        Q --> R{HTTP response}
        R -->|429/503| S[AdaptiveBackpressureController<br/>halve rate]
        R -->|retryable| T[Exponential backoff + jitter]
        T --> P
        R -->|success| U[onSuccess / recover rate]
    end

    subgraph GATHER["④ Gather collection layer"]
        P --> V[ResultSpillWriter]
        V --> W[compiled-success.ndjson]
        V --> X[row-errors.ndjson]
        W --> Y[GET /job/id/download]
        X --> Y
        V --> Z[GET /job/id/status counters]
    end

    INGEST --> ACCEPT
    F --> SCATTER
    H --> SCATTER
    D --> GATHER
```

## Layer responsibilities

| Layer | Classes | Purpose |
|-------|---------|---------|
| Ingestion | `BatchFileIngestionService`, `PromptCatalog` | Stream-parse JSON array; isolate corrupt rows; spill large inputs to disk |
| Job control | `JobService`, `JobRecord`, `JobStore` | Return `jobId` immediately; run pipeline on background executor |
| Scatter | `WaveScatterGatherExecutor`, `WorkerPool`, `Chunker` | Partition work into waves; bound threads and in-flight HTTP calls |
| Backpressure | `TokenBucketRateLimiter`, `AdaptiveBackpressureController` | Proactive + reactive throttling; per-row retry with jitter |
| Gather | `ResultSpillWriter`, `ReportAggregator`, `ExecutionMetrics` | Append-only NDJSON results; O(1) aggregate metrics per wave |

## Memory model at scale

### Bounded structures (independent of N)

| Resource | Ceiling | Config key |
|----------|---------|------------|
| Worker threads | `workerPoolSize` (default 16) | `workerPoolSize` |
| In-flight HTTP calls | `maxInFlightRequests` (default 32) | `maxInFlightRequests` |
| Scheduled futures per wave | `executionWaveSize` (default 500) | `scaling.executionWaveSize` |
| Latency reservoir | 2,000 samples | fixed in `ExecutionMetrics` |
| Status API error sample | 100 rows | fixed in `ResultSpillWriter` |

### Spill-to-disk thresholds

| Dataset size | Input handling | Result handling |
|--------------|----------------|-----------------|
| ≤ 10,000 prompts | `InMemoryPromptCatalog` | NDJSON gather files (always) |
| > 10,000 prompts | `SpilledPromptCatalog` (`prompts.ndjson`) | NDJSON gather files |
| > 5,000,000 prompts | Rejected at ingest | `maxPromptsPerJob` guard |

### Why 5,000,000 items does not OOM

1. **Streaming ingestion** — Jackson `JsonParser` reads one array element at a time; the full file is never loaded as a single `JsonNode`.
2. **Prompt spill** — After `inMemoryPromptCap` (10k), valid rows append to `prompts.ndjson`; only one wave (~500 items) is loaded at execution time.
3. **Wave executor** — At most `executionWaveSize` `CompletableFuture` instances exist per wave; waves are processed sequentially.
4. **Gather spill** — Each success/error is appended to NDJSON and released; `ExecutionMetrics` keeps a fixed-size latency reservoir, not all rows.
5. **No raw response retention** — `retainRawResponses: false` drops provider JSON blobs from heap (default).
6. **Hard cap** — `maxPromptsPerJob: 5000000` fails fast before unbounded disk growth.

### Rough heap estimate (5M rows, 200-byte prompts)

| Component | Approximate heap |
|-----------|------------------|
| One execution wave (500 prompts) | ~100 KB |
| Worker pool + HTTP buffers | ~32 concurrent × response size |
| Metrics reservoir | ~2k × 16 B |
| **Total process heap (steady state)** | **≪ 1 GB** (dominated by JVM + HTTP, not dataset) |

Disk grows linearly: ~5M × (prompt + response) bytes in NDJSON gather files.

## Operational thresholds

| Threshold | Recommended action |
|-----------|-------------------|
| ≤ 1,000 | Default quickstart / dev (`sample_batch.json` template) |
| 1k – 10k | Increase `workerPoolSize` / `requestsPerSecond` |
| 10k – 500k | Lower `inMemoryPromptCap` if heap constrained; monitor disk |
| 500k – 5M | Dedicated host; tune `executionWaveSize`; consider sharding input into multiple jobs |
| > 5M | Split into multiple jobs or raise `maxPromptsPerJob` with proportional disk planning |
