import argparse
import sys
from pathlib import Path

# Giúp chạy trực tiếp `python scripts\generate_logs.py` mà không cần set PYTHONPATH=src
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from stream_analytics.generator import generate_logs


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