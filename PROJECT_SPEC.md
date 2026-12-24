# Project Spec: `py-stream-analytics`

**Version:** 1.1.0 | **Status:** Approved | **Runtime:** Python 3.12+ (100% Stdlib — zero runtime dependencies)

---

## 1. Product Goal & Non-Goals

Build a zero-dependency **Streaming ETL Pipeline + Mini Analytics API** that ingests multi-gigabyte compressed API access logs (`.jsonl.gz`) in $O(1)$ memory, isolates malformed rows into a Dead-Letter Queue (DLQ), persists clean events in SQLite, and serves low-latency metrics over HTTP with a thread-safe LRU cache.

**KPIs (Release Gates):**
| Metric | Target | Measurement |
| :--- | :--- | :--- |
| Peak RAM (Ingest) | **< 35 MB** | `tracemalloc` peak on 2M+ rows (~500 MB–1 GB uncompressed) |
| Data Integrity | **100% idempotent, 0 crashes** | Re-ingest inserts `0` new rows; dirty rows go to DLQ |
| Cold Query P95 | **< 100 ms** | Indexed SQLite queries via HTTP |
| Warm Query P95 | **< 5 ms** | LRU cache hit via HTTP |

**Out-of-Scope:** External runtime packages (`pandas`, `pydantic`, `fastapi`, `sqlalchemy`, `redis`, `pytest`), distributed brokers/clustering, Auth/UI, real-time file tailing.

---

## 2. Architecture

```text
[.jsonl / .jsonl.gz] ─(yield)─▶ Extract ─▶ Transform/Validate ─┬─(invalid)─▶ DLQ (.jsonl)
                                                               └─(valid, batch 10k)─▶ SQLite (WAL)
                                                                                          │
                                                  HTTP Clients ◀─ ThreadingHTTPServer + LRU Cache
```

> **Note:** Rename `src/stream-analytics/` → `src/stream_analytics/` so the package is directly importable as `python -m stream_analytics`.

---

## 3. Data Contracts & Storage

### 3.1 Input Event (JSONL)
Each line must be a JSON object with all 8 required fields:

| Field | Type | Rule |
| :--- | :--- | :--- |
| `event_id` | `string` | Valid UUID v4 (idempotency key) |
| `timestamp` | `string` | Valid ISO-8601 UTC (e.g., `2026-12-01T10:15:30Z`) |
| `user_id` | `string` | Non-empty string |
| `endpoint` | `string` | Starts with `/` (e.g., `/api/v1/orders`) |
| `method` | `string` | `GET` \| `POST` \| `PUT` \| `PATCH` \| `DELETE` |
| `status_code` | `integer` | `100`–`599` (reject `bool`) |
| `latency_ms` | `float` | Finite number `>= 0.0` (reject `bool`, `NaN`, `±Inf`) |
| `region` | `string` | Non-empty string (e.g., `ap-southeast-1`) |

### 3.2 Dead-Letter Queue (DLQ)
Written to `data/dlq_<YYYYMMDDTHHMMSSZ>.jsonl` (created lazily on first invalid record):
```json
{
  "line_number": 14205,
  "error_reason": "latency_ms must be >= 0.0",
  "raw_payload": "{\"event_id\": \"...\", \"latency_ms\": -12.5}"
}
```

### 3.3 SQLite Schema
```sql
PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;

CREATE TABLE IF NOT EXISTS api_events (
    event_id    TEXT PRIMARY KEY,
    timestamp   TEXT NOT NULL,
    user_id     TEXT NOT NULL,
    endpoint    TEXT NOT NULL,
    method      TEXT NOT NULL,
    status_code INTEGER NOT NULL,
    latency_ms  REAL NOT NULL,
    region      TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_events_ts_endpoint      ON api_events (timestamp, endpoint);
CREATE INDEX IF NOT EXISTS idx_events_status_ts        ON api_events (status_code, timestamp);
CREATE INDEX IF NOT EXISTS idx_events_endpoint_latency ON api_events (endpoint, latency_ms);
```

---

## 4. Functional Scope & Acceptance Criteria

Canonical CLI entry point: `stream-analytics <command>` (via `python -m stream_analytics <command>`).

| Command | CLI Flags | Acceptance Criteria |
| :--- | :--- | :--- |
| **`generate`** | `--rows` `--output` `--dirty-rate` `--dup-rate` | Creates `.jsonl`/`.jsonl.gz` via streaming write (< 50 MB RAM for 5M rows). Dirty records cover ≥ 4 modes: malformed JSON, negative `latency_ms`, invalid `status_code` (e.g., `999`), missing required fields. |
| **`ingest`** | `--input` `--db` `--batch-size` (default `10000`) | Auto-detects `.jsonl` vs `.jsonl.gz`. Routes bad lines to DLQ and runs to EOF without crashing. Uses transactional `INSERT OR IGNORE` (re-running same file inserts `0` rows). Prints summary: `total_read`, `inserted`, `duplicates_skipped`, `dlq_count`, `elapsed_seconds`, `peak_memory_mb`. |
| **`serve`** | `--db` `--port` (`8000`) `--cache-size` (`128`) `--cache-ttl` (`60`) | Runs `ThreadingHTTPServer` with lock-protected LRU cache (`OrderedDict` + `threading.Lock`, TTL eviction). Returns `Content-Type: application/json` and `X-Cache: HIT \| MISS` on cacheable routes. Invalid params → `400`; unknown routes → `404`. Handles `SIGINT`/`SIGTERM` cleanly (stops loop, closes SQLite). |
| **`benchmark`** | `--input` / `--rows` *(optional defaults)* | Outputs ingestion throughput (`rows/sec`), Peak RAM (`tracemalloc`), and query latency comparison: **Unindexed vs. Indexed vs. LRU Cache Hit**. |

---

## 5. HTTP API Contract

| Method | Path | Query Params | Cache | Response Fields |
| :--- | :--- | :--- | :---: | :--- |
| `GET` | `/health` | — | No | `status`, `total_rows`, `cache` (`hits`, `misses`, `hit_ratio`) |
| `GET` | `/metrics/summary` | `from`, `to` (opt, ISO UTC) | Yes | `total_requests`, `error_count` (`status >= 400`), `error_rate`, `avg_latency_ms` |
| `GET` | `/metrics/top-errors` | `limit` (`1..100`, default `10`), `from`, `to` (opt) | Yes | Top endpoints ranked by 4xx/5xx count descending |
| `GET` | `/metrics/latency` | `endpoint` (req), `from`, `to` (opt) | Yes | `count`, `p50_ms`, `p95_ms`, `p99_ms` |

**Edge cases:**
* `from > to`, malformed ISO timestamp, or invalid `limit` → HTTP `400`.
* Empty result set → HTTP `200` with zeroed counts and `null` latency/rate fields (no `500`).

**Standard error payload:**
```json
{
  "error": {
    "code": "INVALID_PARAMETER",
    "message": "Parameter 'limit' must be an integer between 1 and 100."
  }
}
```

---

## 6. NFRs & Delivery

**Non-Functional Requirements:**
* **Zero deps:** Runs on a clean Python 3.12+ install (no `pip install`).
* **Typing:** 100% type-annotated; passes `pyright` or `mypy` with 0 errors.
* **Memory:** Models use `@dataclass(slots=True, frozen=True)`.
* **Concurrency:** Per-thread or read-only URI SQLite connections under WAL; lock-protected LRU cache.
* **Cross-platform:** Use `pathlib.Path`; avoid OS-specific shell syntax in `Makefile`.

**Milestones:**
1. **M1:** `models.py` + `scripts/generate_logs.py` (verified at 1M rows)
2. **M2:** `extractor.py`, `transformer.py`, `loader.py` (DLQ + idempotency verified)
3. **M3:** `cache.py` + `server.py` (4 endpoints + `X-Cache` verified)
4. **M4:** `cli.py`, `unittest` suite, `benchmark`, `README.md`

**Definition of Done:**
* All KPIs (Section 1) and Functional ACs (Section 4) pass.
* `python -m unittest discover -s tests` → 0 failures, 0 errors.
* Static type check → 0 errors.
* Benchmark results reproduced and documented in `README.md`.
