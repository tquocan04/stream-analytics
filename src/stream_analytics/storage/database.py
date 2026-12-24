import sqlite3
from pathlib import Path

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