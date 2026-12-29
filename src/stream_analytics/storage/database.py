import math
import sqlite3
from pathlib import Path
from typing import Any

TABLE_SQL = """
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
"""

INDEX_SQL = """
CREATE INDEX IF NOT EXISTS idx_events_ts_endpoint
    ON api_events (timestamp, endpoint);
CREATE INDEX IF NOT EXISTS idx_events_status_ts
    ON api_events (status_code, timestamp);
CREATE INDEX IF NOT EXISTS idx_events_endpoint_latency
    ON api_events (endpoint, latency_ms);
CREATE INDEX IF NOT EXISTS idx_events_errors_endpoint_ts
    ON api_events (endpoint, timestamp)
    WHERE status_code >= 400;
CREATE INDEX IF NOT EXISTS idx_events_ts_status_latency
    ON api_events (timestamp, status_code, latency_ms);
"""


def connect_write(db_path: Path) -> sqlite3.Connection:
    """Open SQLite connection configured for fast, memory-bounded batch writes."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA journal_mode = WAL;")
    conn.execute("PRAGMA synchronous = NORMAL;")
    conn.execute("PRAGMA cache_size = -20000;")  # giới hạn page cache ~20 MB
    return conn


def init_table(conn: sqlite3.Connection) -> None:
    """Create api_events table if not present."""
    conn.executescript(TABLE_SQL)

def create_indexes(conn: sqlite3.Connection) -> None:
    """Create 3 analytical indexes if not present."""
    conn.executescript(INDEX_SQL)

def connect_read(db_path: Path) -> sqlite3.Connection:
    """Open a read-only SQLite connection (safe per-thread under WAL)."""
    if not db_path.exists():
        raise FileNotFoundError(f"Database not found: {db_path}")
    
    uri = f"{db_path.resolve().as_uri()}?mode=ro"
    conn = sqlite3.connect(uri, uri=True)
    conn.execute("PRAGMA query_only = ON;")
    conn.execute("PRAGMA cache_size = -16000;") # ~16 MB read cache
    return conn

def _build_where(
    base_conditions: list[str],
    base_params: list[Any],
    from_ts: str | None,
    to_ts: str | None,
) -> tuple[str, list[Any]]:
    conditions = list(base_conditions)
    params = list(base_params)

    if from_ts is not None:
        conditions.append("timestamp >= ?")
        params.append(from_ts)
    if to_ts is not None:
        conditions.append("timestamp <= ?")
        params.append(to_ts)

    where_sql = f"WHERE {' AND '.join(conditions)}" if conditions else ""
    return where_sql, params

def get_total_rows(conn: sqlite3.Connection) -> int:
    row = conn.execute("SELECT COUNT(*) FROM api_events").fetchone()
    return int(row[0]) if row else 0

def get_summary(
    conn: sqlite3.Connection,
    from_ts: str | None = None,
    to_ts: str | None = None,
) -> dict[str, Any]:
    where_sql, params = _build_where([], [], from_ts, to_ts)
    sql = f"""
        SELECT
            COUNT(*) AS total_requests,
            COALESCE(SUM(CASE WHEN status_code >= 400 THEN 1 ELSE 0 END), 0) AS error_count,
            AVG(latency_ms) AS avg_latency_ms
        FROM api_events
        {where_sql}
    """
    total, errors, avg_lat = conn.execute(sql, params).fetchone()
    total_int = int(total)
    errors_int = int(errors)
    return {
        "total_requests": total_int,
        "error_count": errors_int,
        "error_rate": round(errors_int / total_int, 4) if total_int > 0 else None,
        "avg_latency_ms": round(float(avg_lat), 2) if avg_lat is not None else None,
    }

def get_top_errors(
    conn: sqlite3.Connection,
    limit: int = 10,
    from_ts: str | None = None,
    to_ts: str | None = None,
) -> list[dict[str, Any]]:
    where_sql, params = _build_where(["status_code >= 400"], [], from_ts, to_ts)
    params.append(limit)
    sql = f"""
        SELECT endpoint, COUNT(*) AS error_count
        FROM api_events
        {where_sql}
        GROUP BY endpoint
        ORDER BY error_count DESC, endpoint ASC
        LIMIT ?
    """
    rows = conn.execute(sql, params).fetchall()
    return [{"endpoint": str(ep), "error_count": int(cnt)} for ep, cnt in rows]

def get_latency_percentiles(
    conn: sqlite3.Connection,
    endpoint: str,
    from_ts: str | None = None,
    to_ts: str | None = None,
) -> dict[str, Any]:
    where_sql, params = _build_where(["endpoint = ?"], [endpoint], from_ts, to_ts)
    count = int(conn.execute(f"SELECT COUNT(*) FROM api_events {where_sql}", params).fetchone()[0])
    if count == 0:
        return {
            "endpoint": endpoint,
            "count": 0,
            "p50_ms": None,
            "p95_ms": None,
            "p99_ms": None,
        }
    
    def _percentile(p: float) -> float:
        offset = max(0, math.ceil(p * count) - 1)
        val = conn.execute(
            f"SELECT latency_ms FROM api_events {where_sql} ORDER BY latency_ms ASC LIMIT 1 OFFSET ?",
            [*params, offset],
        ).fetchone()[0]
        return round(float(val), 2)
    
    return {
        "endpoint": endpoint,
        "count": count,
        "p50_ms": _percentile(0.50),
        "p95_ms": _percentile(0.95),
        "p99_ms": _percentile(0.99),
    }