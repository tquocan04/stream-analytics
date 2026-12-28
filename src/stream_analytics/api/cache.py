import threading
import time
from collections import OrderedDict
from typing import Any


class TTLLRUCache:
    """Thread-safe LRU cache with per-entry TTL expiration."""

    def __init__(self, max_size: int = 128, ttl_seconds: float = 60.0) -> None:
        if max_size < 1:
            raise ValueError("max_size must be >= 1")

        if ttl_seconds <= 0.0:
            raise ValueError("ttl_seconds must be > 0.0")

        self._max_size = max_size
        self._ttl_seconds = ttl_seconds
        self._items: OrderedDict[str, tuple[float, bytes]] = OrderedDict()
        self._lock = threading.Lock()
        self._hits = 0
        self._misses = 0

    def get(self, key: str) -> bytes | None:
        now = time.monotonic()
        with self._lock:
            entry = self._items.get(key)
            if entry is None:
                self._misses += 1
                return None

            expires_at, value = entry
            if now >= expires_at:
                # Hết hạn → xóa luôn và tính là MISS
                del self._items[key]
                self._misses += 1
                return None

            # Đưa lên cuối (mới dùng gần nhất) và tính HIT
            self._items.move_to_end(key)
            self._hits += 1
            return value

    def set(self, key: str, value: bytes) -> None:
        expires_at = time.monotonic() + self._ttl_seconds
        with self._lock:
            self._items[key] = (expires_at, value)
            self._items.move_to_end(key)
            while len(self._items) > self._max_size:
                self._items.popitem(last=False) # bỏ key lâu chưa dùng nhất (ở đầu)

    def stats(self) -> dict[str, Any]:
        total = self._hits + self._misses
        hit_ratio = round((self._hits / total), 4) if total > 0 else 0.0

        return {
            "size": len(self._items),
            "max_size": self._max_size,
            "ttl_seconds": self._ttl_seconds,
            "hits": self._hits,
            "misses": self._misses,
            "hit_ratio": hit_ratio,
        }


if __name__ == "__main__":
    cache = TTLLRUCache(max_size=2, ttl_seconds=1.0)
    cache.set("a", b"1")
    cache.set("b", b"2")
    print("get a (HIT):", cache.get("a"))     # a thành mới nhất, b thành cũ nhất!
    cache.set("c", b"3")                      # đuổi b (không phải a!)
    print("get b (MISS):", cache.get("b"))
    print("get a (HIT):", cache.get("a"))
    time.sleep(1.1)
    print("get a sau TTL (MISS):", cache.get("a"))
    print("stats:", cache.stats())
