import sqlite3
from collections.abc import Iterator
from dataclasses import dataclass

from stream_analytics.models import ApiEvent

INSERT_SQL = """
INSERT OR IGNORE INTO api_events (
    event_id, timestamp, user_id, endpoint, method, status_code, latency_ms, region
) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
"""


@dataclass(slots=True)
class LoadStats:
    inserted: int = 0
    duplicates_skipped: int = 0


def _flush_batch(
    conn: sqlite3.Connection,
    batch: list[tuple[str, str, str, str, str, int, float, str]],
) -> tuple[int, int]:
    """Commit one batch in a single transaction. Return (inserted, skipped)."""
    before = conn.total_changes
    with conn:  # tự động COMMIT khi xong, ROLLBACK nếu lỗi
        conn.executemany(INSERT_SQL, batch)
    inserted = conn.total_changes - before
    skipped = len(batch) - inserted
    batch.clear()
    return inserted, skipped


def load_events(
    events: Iterator[ApiEvent],
    conn: sqlite3.Connection,
    batch_size: int = 10_000,
) -> LoadStats:
    if batch_size < 1:
        raise ValueError("batch_size must be >= 1")

    stats = LoadStats()
    batch: list[tuple[str, str, str, str, str, int, float, str]] = []

    for event in events:
        batch.append((
            event.event_id,
            event.timestamp,
            event.user_id,
            event.endpoint,
            event.method,
            event.status_code,
            event.latency_ms,
            event.region,
        ))
        if len(batch) >= batch_size:
            ins, skip = _flush_batch(conn, batch)
            stats.inserted += ins
            stats.duplicates_skipped += skip

    if batch:  # đừng quên lô lẻ cuối file!
        ins, skip = _flush_batch(conn, batch)
        stats.inserted += ins
        stats.duplicates_skipped += skip

    return stats