import json
import signal
import sqlite3
import threading
from collections.abc import Callable
from contextlib import closing
from datetime import datetime, timedelta
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, cast
from urllib.parse import parse_qs, urlsplit

from stream_analytics.api.cache import TTLLRUCache
from stream_analytics.storage.database import (
    connect_read,
    get_latency_percentiles,
    get_summary,
    get_top_errors,
    get_total_rows,
)


class BadRequestError(ValueError):
    """Raised when an HTTP query parameter is invalid."""


def _first_param(query: dict[str, list[str]], name: str) -> str | None:
    values = query.get(name)
    if not values:
        return None
    cleaned = values[0].strip()
    return cleaned if cleaned else None


def _parse_iso_utc(raw: str, name: str) -> str:
    if "T" not in raw:
        raise BadRequestError(f"Parameter '{name}' must be a valid ISO-8601 UTC timestamp.")
    try:
        dt = datetime.fromisoformat(raw)
    except ValueError as exc:
        raise BadRequestError(
            f"Parameter '{name}' must be a valid ISO-8601 UTC timestamp."
        ) from exc

    if dt.tzinfo is None or dt.utcoffset() != timedelta(0):
        raise BadRequestError(f"Parameter '{name}' must be in UTC (Z or +00:00).")
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def _parse_time_range(query: dict[str, list[str]]) -> tuple[str | None, str | None]:
    raw_from = _first_param(query, "from")
    raw_to = _first_param(query, "to")

    from_ts = _parse_iso_utc(raw_from, "from") if raw_from is not None else None
    to_ts = _parse_iso_utc(raw_to, "to") if raw_to is not None else None

    if from_ts is not None and to_ts is not None and from_ts > to_ts:
        raise BadRequestError("Parameter 'from' must be earlier than or equal to 'to'.")
    return from_ts, to_ts


def _parse_limit(query: dict[str, list[str]], default: int = 10) -> int:
    raw = _first_param(query, "limit")
    if raw is None:
        return default
    try:
        limit = int(raw)
    except ValueError as exc:
        raise BadRequestError("Parameter 'limit' must be an integer between 1 and 100.") from exc

    if not (1 <= limit <= 100):
        raise BadRequestError("Parameter 'limit' must be an integer between 1 and 100.")
    return limit


def _parse_endpoint(query: dict[str, list[str]]) -> str:
    endpoint = _first_param(query, "endpoint")
    if endpoint is None or not endpoint.startswith("/"):
        raise BadRequestError("Parameter 'endpoint' is required and must start with '/'.")
    return endpoint


class AnalyticsHTTPServer(ThreadingHTTPServer):
    """Multi-threaded HTTP server holding shared LRU cache & per-thread SQLite connections."""

    allow_reuse_address = True

    def __init__(
        self,
        server_address: tuple[str, int],
        db_path: Path,
        cache_size: int = 128,
        cache_ttl: float = 60.0,
    ) -> None:
        if not db_path.exists():
            raise FileNotFoundError(f"Database not found: {db_path}")

        self.db_path = db_path
        self.cache = TTLLRUCache(max_size=cache_size, ttl_seconds=cache_ttl)
        super().__init__(server_address, AnalyticsHandler)

    

class AnalyticsHandler(BaseHTTPRequestHandler):
    """HTTP GET handler for the 4 analytics endpoints."""

    @property
    def app_server(self) -> AnalyticsHTTPServer:
        return cast(AnalyticsHTTPServer, self.server)

    def do_GET(self) -> None:
        parts = urlsplit(self.path)
        path = parts.path
        query = parse_qs(parts.query)

        try:
            if path == "/health":
                with closing(connect_read(self.app_server.db_path)) as conn:
                    payload = {
                        "status": "ok",
                        "total_rows": get_total_rows(conn),
                        "cache": self.app_server.cache.stats(),
                    }
                body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
                self._send_json(HTTPStatus.OK, body)
                return

            if path == "/metrics/summary":
                from_ts, to_ts = _parse_time_range(query)
                cache_key = f"{path}|from={from_ts}|to={to_ts}"
                self._serve_cached(
                    cache_key,
                    lambda conn: get_summary(conn, from_ts=from_ts, to_ts=to_ts),
                )
                return

            if path == "/metrics/top-errors":
                from_ts, to_ts = _parse_time_range(query)
                limit = _parse_limit(query)
                cache_key = f"{path}|limit={limit}|from={from_ts}|to={to_ts}"
                self._serve_cached(
                    cache_key,
                    lambda conn: get_top_errors(conn, limit=limit, from_ts=from_ts, to_ts=to_ts),
                )
                return

            if path == "/metrics/latency":
                from_ts, to_ts = _parse_time_range(query)
                endpoint = _parse_endpoint(query)
                cache_key = f"{path}|endpoint={endpoint}|from={from_ts}|to={to_ts}"
                self._serve_cached(
                    cache_key,
                    lambda conn: get_latency_percentiles(
                        conn, endpoint=endpoint, from_ts=from_ts, to_ts=to_ts
                    ),
                )
                return

            self._send_error_json(HTTPStatus.NOT_FOUND, "NOT_FOUND", f"Unknown route: {path}")
        except BadRequestError as exc:
            self._send_error_json(HTTPStatus.BAD_REQUEST, "INVALID_PARAMETER", str(exc))
        except (sqlite3.Error, OSError) as exc:
            self._send_error_json(
                HTTPStatus.INTERNAL_SERVER_ERROR,
                "INTERNAL_ERROR",
                f"Unexpected server error: {exc}",
            )

    def _serve_cached(
        self,
        cache_key: str,
        loader: Callable[[sqlite3.Connection], Any],
    ) -> None:
        cached = self.app_server.cache.get(cache_key)
        if cached is not None:
            self._send_json(HTTPStatus.OK, cached, cache_status="HIT")
            return

        with closing(connect_read(self.app_server.db_path)) as conn:
            data = loader(conn)
        body = json.dumps(data, separators=(",", ":")).encode("utf-8")
        self.app_server.cache.set(cache_key, body)
        self._send_json(HTTPStatus.OK, body, cache_status="MISS")

    def _send_json(
        self,
        status: HTTPStatus,
        body: bytes,
        cache_status: str | None = None,
    ) -> None:
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        if cache_status is not None:
            self.send_header("X-Cache", cache_status)
        self.end_headers()
        self.wfile.write(body)

    def _send_error_json(self, status: HTTPStatus, code: str, message: str) -> None:
        payload = {"error": {"code": code, "message": message}}
        body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        self._send_json(status, body)


def run_server(
    db_path: Path,
    host: str = "127.0.0.1",
    port: int = 8000,
    cache_size: int = 128,
    cache_ttl: float = 60.0,
) -> None:
    server = AnalyticsHTTPServer(
        (host, port),
        db_path=db_path,
        cache_size=cache_size,
        cache_ttl=cache_ttl,
    )

    def _handle_shutdown(_signum: int, _frame: Any) -> None:
        # Gọi shutdown() trên thread phụ để tránh deadlock với serve_forever()
        threading.Thread(target=server.shutdown, daemon=True).start()

    signal.signal(signal.SIGINT, _handle_shutdown)
    signal.signal(signal.SIGTERM, _handle_shutdown)

    print(f"Serving analytics API on http://{host}:{port} (db={db_path})")
    try:
        server.serve_forever()
    finally:
        server.server_close()
        print("Server stopped cleanly.")


if __name__ == "__main__":
    run_server(Path("data/analytics_fast.db"))