import argparse
import json
import time
import tracemalloc
from contextlib import closing
from pathlib import Path

from stream_analytics.api.server import run_server
from stream_analytics.benchmark import run_benchmark
from stream_analytics.etl.extractor import iter_lines
from stream_analytics.etl.loader import load_events
from stream_analytics.etl.transformer import TransformStats, transform_lines
from stream_analytics.generator import generate_logs
from stream_analytics.storage.database import connect_write, create_indexes, init_table


def _cmd_ingest(args: argparse.Namespace) -> None:
    tracemalloc.start()
    start_time = time.perf_counter()

    transform_stats = TransformStats()
    with closing(connect_write(args.db)) as conn:
        init_table(conn)
        lines = iter_lines(args.input)
        events = transform_lines(lines, dlq_dir=args.dlq_dir, stats=transform_stats)
        load_stats = load_events(events, conn, batch_size=args.batch_size)
        create_indexes(conn)

    elapsed = time.perf_counter() - start_time
    _, peak_bytes = tracemalloc.get_traced_memory()
    tracemalloc.stop()

    summary = {
        "total_read": transform_stats.total_read,
        "inserted": load_stats.inserted,
        "duplicates_skipped": load_stats.duplicates_skipped,
        "dlq_count": transform_stats.dlq_count,
        "dlq_path": str(transform_stats.dlq_path) if transform_stats.dlq_path else None,
        "elapsed_seconds": round(elapsed, 2),
        "peak_memory_mb": round(peak_bytes / (1024 * 1024), 2),
    }
    print(json.dumps(summary, indent=2))


def _cmd_serve(args: argparse.Namespace) -> None:
    run_server(
        db_path=args.db,
        host=args.host,
        port=args.port,
        cache_size=args.cache_size,
        cache_ttl=args.cache_ttl,
    )


def _cmd_generate(args: argparse.Namespace) -> None:
    stats = generate_logs(
        output=args.output,
        rows=args.rows,
        dirty_rate=args.dirty_rate,
        dup_rate=args.dup_rate,
        seed=args.seed,
    )
    print(json.dumps(stats, indent=2))


def _cmd_benchmark(args: argparse.Namespace) -> None:
    run_benchmark(
        rows=args.rows,
        input_path=args.input,
        batch_size=args.batch_size,
        query_runs=args.runs,
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="stream-analytics",
        description="Zero-dependency Streaming ETL Pipeline & Mini Analytics API.",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    # Subcommand: generate (AC 1.1)
    gen_p = subparsers.add_parser("generate", help="Generate synthetic API access logs.")
    gen_p.add_argument("--rows", type=int, default=100_000, help="Total rows to generate")
    gen_p.add_argument("--output", type=Path, required=True, help="Output .jsonl or .jsonl.gz")
    gen_p.add_argument("--dirty-rate", type=float, default=0.02, help="Dirty record ratio [0.0..1.0]")
    gen_p.add_argument("--dup-rate", type=float, default=0.01, help="Duplicate ratio [0.0..1.0]")
    gen_p.add_argument("--seed", type=int, default=None, help="Random seed")
    gen_p.set_defaults(func=_cmd_generate)

    # Subcommand: ingest (AC 2.1 - 2.4)
    ingest_p = subparsers.add_parser("ingest", help="Stream logs into SQLite with DLQ.")
    ingest_p.add_argument("--input", type=Path, required=True, help="Input .jsonl or .jsonl.gz")
    ingest_p.add_argument("--db", type=Path, required=True, help="Target SQLite database path")
    ingest_p.add_argument("--batch-size", type=int, default=10_000, help="Rows per commit batch")
    ingest_p.add_argument("--dlq-dir", type=Path, default=Path("data"), help="DLQ output folder")
    ingest_p.set_defaults(func=_cmd_ingest)

    # Subcommand: serve (AC 3.1)
    serve_p = subparsers.add_parser("serve", help="Start the Analytics HTTP API server.")
    serve_p.add_argument("--db", type=Path, required=True, help="SQLite database path")
    serve_p.add_argument("--host", type=str, default="127.0.0.1", help="Bind host")
    serve_p.add_argument("--port", type=int, default=8000, help="Bind port")
    serve_p.add_argument("--cache-size", type=int, default=128, help="Max LRU cache entries")
    serve_p.add_argument("--cache-ttl", type=float, default=60.0, help="Cache TTL in seconds")
    serve_p.set_defaults(func=_cmd_serve)

    # Subcommand: benchmark (AC 4.1)
    bench_p = subparsers.add_parser("benchmark", help="Run ingestion & query performance benchmarks.")
    bench_p.add_argument("--input", type=Path, default=None, help="Existing .jsonl/.jsonl.gz file")
    bench_p.add_argument("--rows", type=int, default=100_000, help="Rows to generate if --input omitted")
    bench_p.add_argument("--batch-size", type=int, default=10_000, help="Rows per commit batch")
    bench_p.add_argument("--runs", type=int, default=3, help="Query repetitions per measurement")
    bench_p.set_defaults(func=_cmd_benchmark)

    return parser


def main() -> None:
    parser = build_parser()
    args = parser.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
