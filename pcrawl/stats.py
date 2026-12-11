from __future__ import annotations

import threading
from typing import Any

# Counters are spread over independent locks so workers bumping different
# keys do not serialize on one global mutex.
_SHARDS = 8


class Stats:
    """Small thread-safe counter store.

    In process mode each worker owns a separate ``Stats`` instance; aggregate
    counters through your own monitoring sink when you need cluster-wide totals.
    """

    def __init__(self) -> None:
        self._shards: list[tuple[dict[str, int | float], threading.Lock]] = [
            ({}, threading.Lock()) for _ in range(_SHARDS)
        ]

    def _shard(self, key: str) -> tuple[dict[str, int | float], threading.Lock]:
        return self._shards[hash(key) % _SHARDS]

    def inc(self, key: str, value: int | float = 1) -> None:
        values, lock = self._shard(key)
        with lock:
            values[key] = values.get(key, 0) + value

    def set(self, key: str, value: int | float) -> None:
        values, lock = self._shard(key)
        with lock:
            values[key] = value

    def get(self, key: str, default: Any = 0) -> Any:
        values, lock = self._shard(key)
        with lock:
            return values.get(key, default)

    def snapshot(self) -> dict[str, int | float]:
        merged: dict[str, int | float] = {}
        for values, lock in self._shards:
            with lock:
                merged.update(values)
        return merged

    def merge(self, values: dict[str, int | float]) -> None:
        for key, value in values.items():
            self.inc(key, value)
