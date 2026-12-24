import json
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import TextIO

from stream_analytics.models import ApiEvent, EventValidationError


@dataclass(slots=True)
class TransformStats:
    total_read: int = 0
    valid_count: int = 0
    dlq_count: int = 0
    dlq_path: Path | None = None


class DLQWriter:
    """Lazy-opened Dead-Letter Queue writer (only creates file on first error)."""

    def __init__(self, dlq_dir: Path) -> None:
        self._dlq_dir = dlq_dir
        self._path: Path | None = None
        self._fh: TextIO | None = None

    @property
    def path(self) -> Path | None:
        return self._path

    def write(self, line_number: int, error_reason: str, raw_payload: str) -> None:
        if self._fh is None:
            self._dlq_dir.mkdir(parents=True, exist_ok=True)
            ts = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
            self._path = self._dlq_dir / f"dlq_{ts}.jsonl"
            self._fh = self._path.open(mode="w", encoding="utf-8")

        entry = {
            "line_number": line_number,
            "error_reason": error_reason,
            "raw_payload": raw_payload,
        }
        self._fh.write(json.dumps(entry, separators=(",", ":")) + "\n")

    def close(self) -> None:
        if self._fh is not None:
            self._fh.close()
            self._fh = None


def transform_lines(
    lines: Iterator[tuple[int, str]],
    dlq_dir: Path,
    stats: TransformStats,
) -> Iterator[ApiEvent]:
    dlq = DLQWriter(dlq_dir)
    try:
        for line_number, raw_line in lines:
            stats.total_read += 1
            try:
                payload = json.loads(raw_line)
                event = ApiEvent.from_dict(payload)
            except json.JSONDecodeError as exc:
                dlq.write(line_number, f"invalid JSON: {exc.msg}", raw_line)
                stats.dlq_count += 1
                continue
            except EventValidationError as exc:
                dlq.write(line_number, str(exc), raw_line)
                stats.dlq_count += 1
                continue

            stats.valid_count += 1
            yield event
    finally:
        dlq.close()
        stats.dlq_path = dlq.path


if __name__ == "__main__":
    from stream_analytics.etl.extractor import iter_lines

    stats = TransformStats()
    for event in transform_lines(iter_lines(Path("data/test1.jsonl")), Path("data"), stats):
        print("OK:", event.event_id, event.endpoint, event.status_code)
    print("STATS:", stats)