# Batch Evaluation Engine

Production-oriented asynchronous batch evaluation engine in Java 21. Ingests **`sample_batch.json`** (JSON array only), returns a `jobId` immediately, executes scatter-gather inference in the background with bounded memory, enforces API backpressure on HTTP 429, isolates row-level failures, and exposes job tracking via REST.

> Full architecture diagram and scale analysis: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)

## Quickstart (1,000 prompts)

### 1. Prerequisites

- JDK 21+
- Maven 3.9+
- `INFERENCE_API_KEY` (Groq or OpenAI-compatible provider)

### 2. Generate the 1,000-prompt input file

```bash
cd batch-eval-engine

# Auto-generated on first server start, or run manually:
mvn -q exec:java \
  -Dexec.mainClass="com.batch.eval.tools.SampleBatchGenerator" \
  -Dexec.args="sample_batch.json 1000"
```

### 3. Input template (`sample_batch.json`)

JSON **array** format only — see [templates/sample_batch.template.json](templates/sample_batch.template.json):

```json
[
  {
    "id": "prompt-0001",
    "prompt": "Summarize batch throughput test item 1 in one sentence.",
    "metadata": { "index": 1, "suite": "throughput" }
  }
]
```

### 4. Build and run

```bash
export INFERENCE_API_KEY=gsk_...
mvn -q package
java -jar target/batch-eval-engine-1.0.0-SNAPSHOT.jar
```

### 5. Submit and poll

```bash
# Returns jobId immediately — inference runs in background
curl -X POST http://localhost:8080/jobs

# Track progress
curl http://localhost:8080/job/{jobId}/status

# Download compiled successes + row errors
curl http://localhost:8080/job/{jobId}/download
```

## Architecture (summary)

```mermaid
flowchart LR
  subgraph ingest [Ingestion]
    JSON[sample_batch.json] --> Stream[Streaming parser]
    Stream --> Catalog[PromptCatalog]
  end
  subgraph scatter [Scatter]
    Catalog --> Waves[Wave executor]
    Waves --> Pool[Bounded WorkerPool]
    Pool --> API[Inference API]
  end
  subgraph throttle [Backpressure]
    API --> Bucket[Token bucket]
    Bucket --> Adaptive[429 adaptive throttle]
    Adaptive --> Retry[Backoff + jitter]
  end
  subgraph gather [Gather]
    API --> Spill[NDJSON spill files]
    Spill --> Download[GET /download]
  end
```

| Stage | Key classes |
|-------|-------------|
| Ingestion | `BatchFileIngestionService`, `InMemoryPromptCatalog`, `SpilledPromptCatalog` |
| Scatter | `WaveScatterGatherExecutor`, `WorkerPool` |
| Backpressure | `TokenBucketRateLimiter`, `AdaptiveBackpressureController` |
| Gather | `ResultSpillWriter`, `ExecutionMetrics` |

## Scale thresholds

Configuration in `application.json` → `scaling`:

```json
"scaling": {
  "maxPromptsPerJob": 5000000,
  "inMemoryPromptCap": 10000,
  "executionWaveSize": 500,
  "retainRawResponses": false
}
```

| Dataset size | Behaviour | Heap impact |
|--------------|-----------|-------------|
| **1,000** (default) | In-memory catalog; wave size 500 | Minimal (~MB) |
| **10,001+** | Input spilled to `prompts.ndjson` | Capped at one wave in heap |
| **5,000,000** | Streaming ingest + wave execution + NDJSON gather | **No full-dataset OOM** — see below |
| **> 5,000,000** | Rejected at ingest (`maxPromptsPerJob`) | — |

### How 5,000,000 items avoid OOM

1. **Streaming JSON parse** — one row at a time, never materializes the full array.
2. **Prompt spill** — rows beyond 10k append to disk; executor loads 500 at a time.
3. **Wave-bound futures** — at most `executionWaveSize` concurrent tasks scheduled per wave.
4. **Gather spill** — successes/errors append to NDJSON; not held in `ArrayList`.
5. **Metrics reservoir** — latency percentiles use a fixed 2,000-sample window.
6. **`retainRawResponses: false`** — provider JSON blobs are not kept on heap.

Steady-state heap stays bounded by **worker pool + one wave + HTTP buffers**, not by N.

## Configuration

```json
{
  "workerPoolSize": 16,
  "maxInFlightRequests": 32,
  "requestsPerSecond": 20.0,
  "endpoint": {
    "url": "https://api.groq.com/openai/v1/chat/completions",
    "model": "meta-llama-3-8b-instruct"
  },
  "scaling": {
    "maxPromptsPerJob": 5000000,
    "inMemoryPromptCap": 10000,
    "executionWaveSize": 500,
    "retainRawResponses": false
  }
}
```

## Testing

```bash
mvn test
```

| Suite | Coverage |
|-------|----------|
| Unit | Ingestion, validation, chunking, rate limiters, spill I/O, metrics, reports |
| Integration | Full HTTP submit → status → download with corrupt rows + 429/500 failures |
| API | `JobApiHandler` REST contract |

## CI/CD

GitHub Actions runs on every push:

- `mvn verify` — full test suite
- `mvn package` — fat JAR build

Workflow: [.github/workflows/ci.yml](.github/workflows/ci.yml)

## API reference

| Method | Path | Description |
|--------|------|-------------|
| `POST` | `/jobs` | Ingest `sample_batch.json`, return `jobId` (202) |
| `GET` | `/job/{id}/status` | Progress, counts, recent errors |
| `GET` | `/job/{id}/download` | Compiled success array + all row errors |

## Project layout

```
src/main/java/com/batch/eval/
  ingestion/     # Streaming ingest + prompt catalogs
  engine/        # Wave scatter-gather + worker pool
  ratelimit/     # Token bucket + adaptive backpressure
  job/           # Job lifecycle + result spill
  api/           # HTTP server
docs/
  ARCHITECTURE.md
templates/
  sample_batch.template.json
```
