import argparse
import gzip
import json
import random
import time
import uuid
from collections import deque
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, TextIO

ENDPOINTS = ("/api/v1/orders", "/api/v1/users", "/api/v1/payments", "/api/v1/auth/login", "/api/v1/products")
METHODS = ("GET", "POST", "PUT", "PATCH", "DELETE")
REGIONS = ("ap-southeast-1", "us-east-1", "eu-west-1", "ap-northeast-1")
STATUS_CODES = (200, 201, 204, 301, 400, 401, 404, 500, 502, 503)
STATUS_WEIGHTS = (55, 15, 10, 5, 4, 2, 4, 2, 2, 1)



def _make_valid_event(
    rng: random.Random,
    base_ts: int,
    span_seconds: int
) -> dict[str, Any]:
    event_ts = base_ts + rng.randint(0, span_seconds)
    timestamp = datetime.fromtimestamp(event_ts, tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")

    latency = round(rng.lognormvariate(3.5, 0.8), 2)
    status_code = rng.choices(STATUS_CODES, weights=STATUS_WEIGHTS, k=1)[0]

    return {
        "event_id": str(uuid.uuid4()),
        "user_id": f"user_{rng.randint(1, 5000):04d}",
        "endpoint": rng.choice(ENDPOINTS),
        "method": rng.choice(METHODS),
        "region": rng.choice(REGIONS),
        "timestamp": timestamp,
        "latency_ms": latency,
        "status_code": status_code
    }

def _make_dirty_line(event: dict[str, Any], rng: random.Random) -> str:
    mode = rng.randrange(4)         # random 0, 1, 2, 3

    if mode == 0:
        return '{"event_id": "broken_json", "status_code": 200'
    elif mode == 1:
        event["latency_ms"] = -12.5
    elif mode == 2:
        event["status_code"] = 999
    else:
        del event["region"]

    return json.dumps(event, separators=(",", ":"))

# dùng with _open_output(output) as fh: để luôn đóng file an toàn.
def _open_output(path: Path) -> TextIO:
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.suffix == ".gz":
        return gzip.open(path, mode="wt", encoding="utf-8", compresslevel=1)
    return path.open(mode="w", encoding="utf-8")


def generate_logs(
    output: Path,
    rows: int,
    dirty_rate: float,
    dup_rate: float,
    seed: int | None = None
) -> dict[str, int | float | str]:
    # Bước 1: Validate
    if rows < 0:
        raise ValueError("rows must be greater or equal than 0")
    if not (0.0 <= dirty_rate <= 1.0):
        raise ValueError("dirty_rate must be in range 0 to 1")
    if not (0.0 <= dup_rate <= 1.0):
        raise ValueError("dup_rate must be in range 0 to 1")
    if (dirty_rate + dup_rate) > 1.0:
        raise ValueError("dirty_rate + dup_rate must be <= 1")

    # Bước 2: Khởi tạo trước vòng lặp
    start_time = time.perf_counter()
    rng = random.Random(seed)
    span_seconds = 7 * 86400
    base_ts = int(datetime.now(UTC).timestamp()) - span_seconds
    recent_ids: deque[str] = deque(maxlen=1000)        # giữ RAM cố định

    valid_count = 0
    dirty_count = 0
    dup_count = 0

    # Bước 3: Mở file 1 lần bên ngoài, lặp ghi từng dòng bên trong
    with _open_output(output) as fh:
        for _ in range(rows):
            roll = rng.random() # số ngẫu nhiên từ 0.0 đến < 1.0
            event = _make_valid_event(rng, base_ts, span_seconds)

            if roll < dirty_rate:
                fh.write(_make_dirty_line(event, rng) + "\n")
                dirty_count += 1
            elif recent_ids and roll < dirty_rate + dup_rate:
                event["event_id"] = rng.choice(recent_ids)
                fh.write(json.dumps(event, separators=(",", ":")) + "\n")
                dup_count += 1
            else:
                recent_ids.append(event["event_id"])
                fh.write(json.dumps(event, separators=(",", ":")) + "\n")
                valid_count += 1

    # Bước 4: Tính thời gian & dung lượng file, trả về summary
    elapsed = time.perf_counter() - start_time
    size_mb = output.stat().st_size / (1024 * 1024)
    return {
        "total_rows": rows,
        "valid_rows": valid_count,
        "dirty_rows": dirty_count,
        "duplicate_rows": dup_count,
        "output": str(output),
        "size_mb": round(size_mb, 2),
        "elapsed_seconds": round(elapsed, 2),
    }


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Generate synthetic API access logs (.jsonl / .jsonl.gz)."
    )
    parser.add_argument("--rows", type=int, default=100_000, help="Total rows to generate")
    parser.add_argument("--output", type=Path, required=True, help="Output file path (.jsonl or .jsonl.gz)")
    parser.add_argument("--dirty-rate", type=float, default=0.02, help="Dirty record ratio [0.0..1.0]")
    parser.add_argument("--dup-rate", type=float, default=0.01, help="Duplicate event_id ratio [0.0..1.0]")
    parser.add_argument("--seed", type=int, default=None, help="Random seed for reproducible output")
    args = parser.parse_args()
    stats = generate_logs(
        output=args.output,
        rows=args.rows,
        dirty_rate=args.dirty_rate,
        dup_rate=args.dup_rate,
        seed=args.seed,
    )
    print(stats)


if __name__ == "__main__":
    main()