# `py-stream-analytics`

A self-contained, **zero-dependency Streaming ETL Pipeline and Mini Analytics API** built purely with the **Python 3.12+ Standard Library**.

It ingests large compressed API access logs (`.jsonl` / `.jsonl.gz`) in constant $O(1)$ Python memory, routes malformed records to a Dead-Letter Queue (DLQ), persists clean events idempotently into SQLite (WAL mode) with covering & partial analytical indexes, and serves low-latency metrics over HTTP backed by a custom thread-safe TTL-LRU cache.

---

## Architecture

```text
[.jsonl / .jsonl.gz] ─(yield)─▶ Extract ─▶ Transform / Validate ─┬─(invalid)─▶ DLQ (data/dlq_<UTC>.jsonl)
                                                                 └─(valid, batch 10k)─▶ SQLite (WAL + INSERT OR IGNORE)
                                                                                                │
                                                      HTTP Clients ◀── ThreadingHTTPServer + Thread-Safe TTL-LRU Cache
```

### Key Engineering Highlights
- **Zero Runtime Dependencies:** Runs on a clean Python 3.12+ installation (`gzip`, `json`, `sqlite3`, `http.server`, `collections`, `threading`, `tracemalloc`, `argparse`).
- **Constant $O(1)$ Memory:** Line-by-line generators (`yield`), bounded duplicate ring buffer (`deque(maxlen=1000)`), and `@dataclass(slots=True, frozen=True)` models keep peak Python heap at **~5 MB** even at 1M+ rows.
- **Fault Tolerance & Idempotency:** Strict validation (UUID v4, UTC ISO-8601, `bool` rejection on numeric fields, `math.isfinite`, status range `100..599`) isolates dirty records into a lazy-created DLQ without crashing; transactional `INSERT OR IGNORE` guarantees re-ingesting the same file inserts `0` duplicate rows.
- **SQLite Query & Write Optimization:** Deferred index creation cuts bulk load time by **~3×**; covering and partial indexes (`WHERE status_code >= 400`) keep analytical queries well under **50 ms** on ~1M rows.
- **Thread-Safe Caching & Concurrency:** Custom `OrderedDict` + `threading.Lock` TTL-LRU cache stores pre-serialized JSON `bytes` for sub-millisecond `X-Cache: HIT` responses; read-only URI SQLite connections (`?mode=ro` + `PRAGMA query_only = ON`) are scoped per request under WAL mode with clean `SIGINT`/`SIGTERM` shutdown.

---

## Benchmark Results

Measured locally on **Python 3.12 (Windows)** via `python -m stream_analytics benchmark`:

### 1. Streaming Ingestion & $O(1)$ Memory (`tracemalloc`)
| Dataset | Ingest Time | Throughput | Index Build | Peak Python RAM | KPI Target |
| :--- | :---: | :---: | :---: | :---: | :---: |
| `100,000` rows (`.jsonl.gz`) | `5.97 s` | `16,754.5 rows/s` | `0.40 s` | **`4.9 MB`** | `< 35 MB` ✅ |
| `1,000,000` rows (`48.7 MB` `.jsonl.gz`) | `124.63 s` | `8,023.6 rows/s` | `11.16 s` | **`5.0 MB`** | `< 35 MB` ✅ |

> **Deferred Indexing Impact (1M rows):** Deferring secondary index creation until after bulk loading (with 20 MB SQLite page cache) reduced total load + index time from **`261.60 s`** → **`86.71 s`** (**3.02× faster**).

### 2. Query Latency on 1,000,000 Rows (`969,954` valid events, median ms)
| Query | Unindexed | Indexed (Covering / Partial) | LRU Cache Hit | Speedup (Indexed) | KPI Target |
| :--- | :---: | :---: | :---: | :---: | :---: |
| `summary_range` (2-day window) | `341.74 ms` | **`44.36 ms`** | **`< 0.01 ms`** | **7.7×** | `< 100 ms` / `< 5 ms` ✅ |
| `top_errors` (`status_code >= 400`) | `373.57 ms` | **`16.43 ms`** | **`< 0.01 ms`** | **22.7×** | `< 100 ms` / `< 5 ms` ✅ |
| `latency_orders` (`P50` / `P95` / `P99`) | `3,277.48 ms` | **`38.54 ms`** | **`< 0.01 ms`** | **85.0×** | `< 100 ms` / `< 5 ms` ✅ |

> **Query Plan Finding:** Adding a partial covering index `idx_events_errors_endpoint_ts ON api_events (endpoint, timestamp) WHERE status_code >= 400` eliminated full-index table lookups that previously took **`15.5 s`** and brought `top_errors` down to **`16.43 ms`** (~944× faster).

---

## Quickstart

### Prerequisites
- Python **3.12+** (no `pip install` required at runtime).

### Set `PYTHONPATH`
**Windows (PowerShell):**
```powershell
$env:PYTHONPATH="src"
```
**Linux / macOS:**
```bash
export PYTHONPATH=src
```

### 1. Generate Synthetic Logs
```bash
python -m stream_analytics generate \
  --rows 1000000 \
  --output data/logs.jsonl.gz \
  --dirty-rate 0.02 \
  --dup-rate 0.01 \
  --seed 42
```
*(Or run the standalone script wrapper: `python scripts/generate_logs.py --rows 1000000 --output data/logs.jsonl.gz`.)*

### 2. Ingest Logs into SQLite
```bash
python -m stream_analytics ingest \
  --input data/logs.jsonl.gz \
  --db data/analytics.db \
  --batch-size 10000
```
Re-running the exact same command inserts `0` new rows (`duplicates_skipped` counts skipped records), and malformed lines are written to `data/dlq_<YYYYMMDDTHHMMSSZ>.jsonl`.

### 3. Start the Analytics HTTP API
```bash
python -m stream_analytics serve \
  --db data/analytics.db \
  --port 8000 \
  --cache-size 128 \
  --cache-ttl 60
```

### 4. Run the Automated Benchmark
```bash
# Quick 100k-row benchmark in a temporary directory
python -m stream_analytics benchmark --rows 100000

# Benchmark against an existing compressed log file
python -m stream_analytics benchmark --input data/logs.jsonl.gz
```

---

## HTTP API Reference

All responses return `Content-Type: application/json`. Cacheable endpoints include `X-Cache: HIT | MISS`.

| Method | Endpoint | Query Parameters | Cacheable | Description |
| :--- | :--- | :--- | :---: | :--- |
| `GET` | `/health` | — | No | Server status, `total_rows`, and LRU cache telemetry (`hits`, `misses`, `hit_ratio`). |
| `GET` | `/metrics/summary` | `from` (opt), `to` (opt) | Yes | `total_requests`, `error_count` (`status >= 400`), `error_rate`, `avg_latency_ms`. |
| `GET` | `/metrics/top-errors` | `limit` (`1..100`, default `10`), `from` (opt), `to` (opt) | Yes | Top endpoints ranked by 4xx/5xx error count descending. |
| `GET` | `/metrics/latency` | `endpoint` (**required**), `from` (opt), `to` (opt) | Yes | `count`, `p50_ms`, `p95_ms`, `p99_ms` for the given endpoint. |

### Example Requests
```bash
curl -i "http://127.0.0.1:8000/health"
curl -i "http://127.0.0.1:8000/metrics/summary?from=2026-12-20T00:00:00Z&to=2026-12-22T00:00:00Z"
curl -i "http://127.0.0.1:8000/metrics/top-errors?limit=5"
curl -i "http://127.0.0.1:8000/metrics/latency?endpoint=/api/v1/orders"
```

### Error Format (`400` / `404` / `500`)
```json
{
  "error": {
    "code": "INVALID_PARAMETER",
    "message": "Parameter 'limit' must be an integer between 1 and 100."
  }
}
```

---

## Project Structure

```text
py-stream-analytics/
├── PROJECT_SPEC.md
├── README.md
├── pyproject.toml
├── scripts/
│   └── generate_logs.py                 # Standalone CLI wrapper for log generation
└── src/
    └── stream_analytics/
        ├── __init__.py
        ├── __main__.py                  # Enables `python -m stream_analytics`
        ├── models.py                    # ApiEvent (@dataclass slots/frozen) & strict validators
        ├── generator.py                 # Constant-memory synthetic log generator
        ├── benchmark.py                 # Ingestion + Unindexed/Indexed/Cache benchmark runner
        ├── cli.py                       # Unified argparse CLI (generate, ingest, serve, benchmark)
        ├── etl/
        │   ├── extractor.py             # Lazy .jsonl / .jsonl.gz line generator
        │   ├── transformer.py           # JSON parsing, validation & lazy DLQ writer
        │   └── loader.py                # Batched transactional INSERT OR IGNORE loader
        ├── storage/
        │   └── database.py              # SQLite WAL setup, covering/partial indexes & read queries
        └── api/
            ├── cache.py                 # Thread-safe OrderedDict TTL-LRU cache
            └── server.py                # ThreadingHTTPServer, routing & graceful shutdown
```

---

## Development Checks

Optional static analysis tools (`pyright`, `ruff`) are configured in `pyproject.toml` as dev-only dependencies:

```bash
ruff check src scripts
pyright src scripts
```
