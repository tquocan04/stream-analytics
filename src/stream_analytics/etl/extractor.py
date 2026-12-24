import gzip
from collections.abc import Iterator
from pathlib import Path
from typing import TextIO


def _open_input(path: Path) -> TextIO:
    if not path.exists():
        raise FileNotFoundError(f"Input file not found: {path}")

    if path.suffix == ".gz":
        return gzip.open(path, mode="rt", encoding="utf-8", errors="replace")

    return path.open(mode="r", encoding="utf-8", errors="replace")

def iter_lines(path: Path) -> Iterator[tuple[int, str]]:
    """Yield (1-based line_number, raw_line) lazily from .jsonl or .jsonl.gz."""
    with _open_input(path) as fh:
        for line_number, raw_line in enumerate(fh, start=1):
            cleaned = raw_line.rstrip("\r\n")
            if not cleaned:
                continue  # bỏ qua dòng trống (vd: xuống dòng cuối file)
            yield line_number, cleaned

if __name__ == "__main__":
    for idx, line in iter_lines(Path("data/test1.jsonl")):
        print(idx, line)
        if idx >= 5:
            break