import json
import sqlite3
import tempfile
import time
import tracemalloc
from collections.abc import Callable
from contextlib import closing
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from stream_analytics.api.cache import TTLLRUCache
from stream_analytics.etl.extractor import iter_lines
from stream_analytics.etl.loader import load_events
from stream_analytics.etl.transformer import TransformStats, transform_lines
from stream_analytics.generator import generate_logs
from stream_analytics.storage.database import (
    connect_read,
    connect_write,
    create_indexes,
    get_latency_percentiles,
    get_summary,
    get_top_errors,
    init_table,
)


def _time_query_ms(fn: Callable[[], Any], runs: int = 3) -> tuple[float, Any]:
    """Run fn multiple times and return (median_ms, last_result)."""
    samples: list[float] = []
    result: Any = None
    for _ in range(runs):
        t0 = time.perf_counter()
        result = fn()
        samples.append((time.perf_counter() - t0) * 1000.0)
    samples.sort()
    return round(samples[len(samples) // 2], 2), result


def _pick_sample_window(conn: sqlite3.Connection) -> tuple[str | None, str | None]:
    """Pick a ~2-day window inside the dataset's actual timestamp range."""
    row = conn.execute("SELECT MIN(timestamp), MAX(timestamp) FROM api_events").fetchone()
    if not row or row[0] is None or row[1] is None:
        return None, None
    min_dt = datetime.fromisoformat(str(row[0]))
    max_dt = datetime.fromisoformat(str(row[1]))
    start_dt = min_dt + timedelta(days=2)
    end_dt = min_dt + timedelta(days=4)
    if start_dt >= max_dt:
        return str(row[0]), str(row[1])
    return (
        start_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
        min(end_dt, max_dt).strftime("%Y-%m-%dT%H:%M:%SZ"),
    )


def run_benchmark(
    rows: int = 100_000,
    input_path: Path | None = None,
    batch_size: int = 10_000,
    query_runs: int = 3,
) -> dict[str, Any]:
    with tempfile.TemporaryDirectory(prefix="stream_analytics_bench_") as tmp:
        tmp_dir = Path(tmp)
        log_path = input_path
        if log_path is None:
            log_path = tmp_dir / "bench.jsonl.gz"
            generate_logs(log_path, rows=rows, dirty_rate=0.02, dup_rate=0.01, seed=42)

        db_path = tmp_dir / "bench.db"
        dlq_dir = tmp_dir / "dlq"

        # 1. Measure Streaming Ingestion (without secondary indexes yet)
        tracemalloc.start()
        t0 = time.perf_counter()
        transform_stats = TransformStats()
        with closing(connect_write(db_path)) as conn:
            init_table(conn)
            lines = iter_lines(log_path)
            events = transform_lines(lines, dlq_dir=dlq_dir, stats=transform_stats)
            load_stats = load_events(events, conn, batch_size=batch_size)
        ingest_sec = time.perf_counter() - t0
        _, peak_bytes = tracemalloc.get_traced_memory()
        tracemalloc.stop()

        peak_mb = round(peak_bytes / (1024 * 1024), 2)
        throughput = round(transform_stats.total_read / ingest_sec, 1) if ingest_sec > 0 else 0.0

        # 2. Measure Unindexed Queries
        with closing(connect_read(db_path)) as rconn:
            from_ts, to_ts = _pick_sample_window(rconn)
            unindexed_summary_ms, _ = _time_query_ms(
                lambda: get_summary(rconn, from_ts=from_ts, to_ts=to_ts), runs=query_runs
            )
            unindexed_errors_ms, _ = _time_query_ms(
                lambda: get_top_errors(rconn, limit=10), runs=query_runs
            )
            unindexed_latency_ms, _ = _time_query_ms(
                lambda: get_latency_percentiles(rconn, endpoint="/api/v1/orders"), runs=query_runs
            )

        # 3. Build Analytical Indexes
        t_idx = time.perf_counter()
        with closing(connect_write(db_path)) as wconn:
            create_indexes(wconn)
        index_sec = round(time.perf_counter() - t_idx, 2)

        # 4. Measure Indexed Queries & Warm LRU Cache
        cache = TTLLRUCache(max_size=128, ttl_seconds=60.0)
        with closing(connect_read(db_path)) as rconn:
            indexed_summary_ms, res_summary = _time_query_ms(
                lambda: get_summary(rconn, from_ts=from_ts, to_ts=to_ts), runs=query_runs
            )
            indexed_errors_ms, res_errors = _time_query_ms(
                lambda: get_top_errors(rconn, limit=10), runs=query_runs
            )
            indexed_latency_ms, res_latency = _time_query_ms(
                lambda: get_latency_percentiles(rconn, endpoint="/api/v1/orders"), runs=query_runs
            )

        cache.set("summary", json.dumps(res_summary).encode("utf-8"))
        cache.set("top_errors", json.dumps(res_errors).encode("utf-8"))
        cache.set("latency", json.dumps(res_latency).encode("utf-8"))

        cached_summary_ms, _ = _time_query_ms(lambda: cache.get("summary"), runs=100)
        cached_errors_ms, _ = _time_query_ms(lambda: cache.get("top_errors"), runs=100)
        cached_latency_ms, _ = _time_query_ms(lambda: cache.get("latency"), runs=100)

    report: dict[str, Any] = {
        "total_read": transform_stats.total_read,
        "inserted": load_stats.inserted,
        "duplicates_skipped": load_stats.duplicates_skipped,
        "dlq_count": transform_stats.dlq_count,
        "ingest_seconds": round(ingest_sec, 2),
        "index_build_seconds": index_sec,
        "throughput_rows_per_sec": throughput,
        "peak_memory_mb": peak_mb,
        "queries_ms": {
            "summary_range": {
                "unindexed": unindexed_summary_ms,
                "indexed": indexed_summary_ms,
                "cache_hit": cached_summary_ms,
            },
            "top_errors": {
                "unindexed": unindexed_errors_ms,
                "indexed": indexed_errors_ms,
                "cache_hit": cached_errors_ms,
            },
            "latency_orders": {
                "unindexed": unindexed_latency_ms,
                "indexed": indexed_latency_ms,
                "cache_hit": cached_latency_ms,
            },
        },
    }
    _print_report(report)
    return report


def _print_report(report: dict[str, Any]) -> None:
    print("\n=== STREAM-ANALYTICS BENCHMARK ===")
    print(
        f"Ingest : {report['total_read']:,} rows in {report['ingest_seconds']}s "
        f"({report['throughput_rows_per_sec']:,.1f} rows/s) | "
        f"Index build: {report['index_build_seconds']}s | "
        f"Peak RAM: {report['peak_memory_mb']} MB"
    )
    print("\nQuery Latency (median ms):")
    print(f"{'Query':<18} {'Unindexed':>12} {'Indexed':>12} {'Cache Hit':>12}")
    print("-" * 58)
    for name, vals in report["queries_ms"].items():
        print(
            f"{name:<18} {vals['unindexed']:>10.2f}ms "
            f"{vals['indexed']:>10.2f}ms {vals['cache_hit']:>10.2f}ms"
        )