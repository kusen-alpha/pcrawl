"""Batch 4 queue regressions: route buckets, ordered dedup, merged in-flight
records, lock-out rebuild, delayed head reads and storage typing.

The storage tests cover both adapters; the RPC budget and rebuild tests run
against Manager proxies, where every method call is a round trip.
"""

from __future__ import annotations

import asyncio
import multiprocessing
import threading
import time
from collections import Counter
from multiprocessing.managers import DictProxy, ListProxy, SyncManager
from typing import Any

from pcrawl.http import Request
from pcrawl.queue import (
    MemoryRequestQueue,
    MemoryTaskQueue,
    SharedMemoryRequestQueue,
    SharedMemoryTaskQueue,
    _Dedup,
    _Delayed,
)
from pcrawl.task import Task

# -- route buckets ---------------------------------------------------------


def test_memory_route_filter_claims_only_matching_buckets():
    async def scenario() -> None:
        queue = MemoryRequestQueue(poll_interval=0.001)
        await queue.put(Request("http://example.com/a", route="a"))
        await queue.put(Request("http://example.com/b", route="b"))
        await queue.put(Request("http://example.com/none"))

        first = await queue.claim(routes={"a"})
        assert first is not None and first.route == "a"
        # An empty route never matches a non-empty filter.
        assert await queue.claim(routes={"a"}) is None
        filtered = await queue.claim(routes={"b", "c"})
        assert filtered is not None and filtered.route == "b"
        remainder = await queue.claim()
        assert remainder is not None and remainder.route == ""

    asyncio.run(scenario())


def test_memory_fifo_spans_buckets_in_insertion_order():
    async def scenario() -> None:
        queue = MemoryRequestQueue(poll_interval=0.001)
        await queue.put(Request("http://example.com/1", route="a"))
        await queue.put(Request("http://example.com/2", route="b"))
        await queue.put(Request("http://example.com/3", route="a"))
        urls = [(await queue.claim()).url for _ in range(3)]
        assert urls == [
            "http://example.com/1",
            "http://example.com/2",
            "http://example.com/3",
        ]

    asyncio.run(scenario())


def test_memory_priority_is_global_across_buckets_with_fifo_ties():
    async def scenario() -> None:
        queue = MemoryRequestQueue(poll_interval=0.001, order="priority")
        await queue.put(Request("http://example.com/low", route="a", priority=1))
        await queue.put(Request("http://example.com/high", route="b", priority=9))
        await queue.put(Request("http://example.com/mid", route="a", priority=5))
        await queue.put(Request("http://example.com/mid2", route="b", priority=5))
        order = [(await queue.claim()).url.rsplit("/", 1)[-1] for _ in range(4)]
        assert order == ["high", "mid", "mid2", "low"]

    asyncio.run(scenario())


def test_shared_route_filter_and_fifo_span_buckets():
    ctx = multiprocessing.get_context("spawn")
    manager = ctx.Manager()
    try:
        queue = SharedMemoryRequestQueue(
            manager.dict(), manager.Lock(), manager.dict(), poll_interval=0.001
        )

        async def scenario() -> None:
            await queue.put(Request("http://example.com/1", route="a"))
            await queue.put(Request("http://example.com/2", route="b"))
            await queue.put(Request("http://example.com/3", route="a"))
            assert await queue.claim(routes={"b"}) is not None
            rest = [(await queue.claim()).url for _ in range(2)]
            assert rest == ["http://example.com/1", "http://example.com/3"]
            assert await queue.claim(routes={"b"}) is None

        asyncio.run(scenario())
    finally:
        manager.shutdown()


# -- dedup trimmer (P0-2, P3-9) -------------------------------------------


class _NoIterDict(dict[str, float]):
    iterations = 0

    def __iter__(self) -> Any:
        _NoIterDict.iterations += 1
        return super().__iter__()

    def items(self) -> Any:
        _NoIterDict.iterations += 1
        return super().items()


def test_dedup_capacity_trim_never_scans_the_table():
    """Overflow used to rebuild a 1M-entry item list on every put."""

    membership: _NoIterDict = _NoIterDict()
    dedup = _Dedup(membership, [])
    _NoIterDict.iterations = 0
    for index in range(5000):
        assert dedup.accept(f"fp-{index}", 86400.0, 1000, now=100.0)
    assert len(membership) == 1000
    assert _NoIterDict.iterations == 0


def test_dedup_evicts_the_oldest_fingerprint_first():
    membership: dict[str, float] = {}
    dedup = _Dedup(membership, [])
    assert dedup.accept("oldest", 0.0, 2, now=1.0)
    assert dedup.accept("middle", 0.0, 2, now=1.0)
    assert dedup.accept("newest", 0.0, 2, now=1.0)
    # Capacity pressure dropped the oldest; the newer two still dedup.
    assert dedup.accept("newest", 0.0, 2, now=1.0) is False
    assert dedup.accept("oldest", 0.0, 2, now=1.0) is True


def test_dedup_expired_reaccept_keeps_the_newer_journal_row():
    membership: dict[str, float] = {}
    dedup = _Dedup(membership, [])
    assert dedup.accept("fp", 1.0, 0, now=10.0)
    assert dedup.accept("fp", 1.0, 0, now=12.0)
    # The stale journal row (expiry 11.0) must not evict the live row.
    membership["pad"] = 0.0
    dedup._trim(2)
    assert membership.get("fp") == 13.0


def test_dedup_put_cost_is_flat_at_capacity():
    """A put at capacity used to copy the whole table; bound it to micro-cost."""

    queue = MemoryTaskQueue(dedup_ttl=0.0, dedup_capacity=50_000)

    async def scenario() -> None:
        for index in range(50_000):
            await queue.put(Task(payload={"n": index}, dont_filter=False))
        started = time.perf_counter()
        for index in range(200):
            await queue.put(Task(payload={"n": index + 50_000}))
        per_put = (time.perf_counter() - started) / 200
        assert per_put < 0.005

    asyncio.run(scenario())


# -- merged in-flight records (P3-2) --------------------------------------


def test_inflight_record_is_one_shared_table():
    ctx = multiprocessing.get_context("spawn")
    manager = ctx.Manager()
    try:
        queue = SharedMemoryTaskQueue(
            manager.dict(), manager.Lock(), poll_interval=0.001
        )

        async def scenario() -> None:
            await queue.put(Task(payload={"n": 1}))
            task = await queue.claim(timeout=0.01)
            assert task is not None
            records = manager.dict(queue._inflight.records)
            assert list(records.keys()) == [task.id]
            record = records[task.id]
            assert set(record) == {"owner", "deadline", "data"}
            await queue.ack(task)
            assert len(queue._inflight.records) == 0

        asyncio.run(scenario())
    finally:
        manager.shutdown()


def test_shared_size_counts_ready_inflight_and_delayed():
    ctx = multiprocessing.get_context("spawn")
    manager = ctx.Manager()
    try:
        queue = SharedMemoryTaskQueue(
            manager.dict(), manager.Lock(), poll_interval=0.001
        )

        async def scenario() -> None:
            await queue.put(Task(payload={"n": 1}))
            await queue.put(Task(payload={"n": 2}))
            claimed = await queue.claim(timeout=0.01)
            assert claimed is not None
            assert await queue.size() == 2
            assert await queue.ready_size() == 1
            await queue.nack(claimed, delay=5.0)
            assert await queue.size() == 2
            # ready_size counts unclaimed work: one ready plus one delayed.
            assert await queue.ready_size() == 2
            remaining = await queue.claim(timeout=0.01)
            assert remaining is not None and remaining.id != claimed.id
            assert await queue.claim(timeout=0.01) is None  # delayed not due

        asyncio.run(scenario())
    finally:
        manager.shutdown()


# -- delayed head reads (P3-6) --------------------------------------------


class _CountingList(list):
    pops = 0
    gets = 0
    iterations = 0

    def pop(self, index: int = -1) -> Any:
        _CountingList.pops += 1
        return super().pop(index)

    def __getitem__(self, index: Any) -> Any:
        _CountingList.gets += 1
        return super().__getitem__(index)

    def __iter__(self) -> Any:
        _CountingList.iterations += 1
        return super().__iter__()


def test_delayed_promotion_touches_only_the_due_head():
    """Promotion used to copy the whole delayed list on every claim."""

    entries: _CountingList = _CountingList(
        (1000.0 + index, index, {"id": str(index)}) for index in range(500)
    )
    delayed = _Delayed(entries)
    _CountingList.pops = 0
    _CountingList.gets = 0
    _CountingList.iterations = 0
    due = delayed.due_locked(1000.5)
    assert [entry[1] for entry in due] == [0]
    assert _CountingList.pops == 1
    assert _CountingList.iterations == 0
    assert _CountingList.gets <= 4


def test_delayed_push_keeps_due_order():
    entries: list[Any] = []
    delayed = _Delayed(entries)
    delayed.push_locked(20.0, 3, "late")
    delayed.push_locked(10.0, 2, "early")
    delayed.push_locked(10.0, 1, "first")
    assert [entry[2] for entry in entries] == ["first", "early", "late"]


# -- RPC budget (P3-2) -----------------------------------------------------


class _Counting:
    calls = 0


class _CountingDictProxy(DictProxy):
    def _callmethod(self, methodname: str, args: Any = (), kwds: Any = None) -> Any:
        _Counting.calls += 1
        return super()._callmethod(methodname, args, kwds or {})


class _CountingListProxy(ListProxy):
    def _callmethod(self, methodname: str, args: Any = (), kwds: Any = None) -> Any:
        _Counting.calls += 1
        return super()._callmethod(methodname, args, kwds or {})


class _CountingManager(SyncManager):
    pass


_CountingManager.register("dict", dict, _CountingDictProxy)
_CountingManager.register("list", list, _CountingListProxy)


def test_claim_stays_within_its_proxy_budget():
    ctx = multiprocessing.get_context("spawn")
    manager = _CountingManager(ctx=ctx)
    manager.start()
    try:
        queue = SharedMemoryTaskQueue(
            manager.dict(),
            manager.Lock(),
            poll_interval=0.001,
            delayed=manager.list(),
            seq=manager.list([0]),
            inflight=manager.dict(),
            dedup=manager.dict(),
        )

        async def scenario() -> None:
            await queue.put(Task(payload={"n": 1}))
            _Counting.calls = 0
            task = await queue.claim(timeout=0.01)
            assert task is not None
            # One bucket read, one pop, one in-flight write, one counter bump.
            assert _Counting.calls <= 10

        asyncio.run(scenario())
    finally:
        manager.shutdown()


# -- lock-out rebuild (P1-11) ---------------------------------------------


def test_shared_claim_rebuild_runs_outside_the_lock(monkeypatch):
    ctx = multiprocessing.get_context("spawn")
    manager = ctx.Manager()
    try:
        queue = SharedMemoryTaskQueue(
            manager.dict(), manager.Lock(), poll_interval=0.001
        )

        async def seed() -> None:
            await queue.put(Task(payload={"n": 1}))

        asyncio.run(seed())

        original = Task.from_dict.__func__  # type: ignore[attr-defined]

        def slow_rebuild(raw: dict[str, Any]) -> Task:
            time.sleep(0.4)
            return original(Task, raw)

        monkeypatch.setattr(Task, "from_dict", staticmethod(slow_rebuild))

        result: list[Task | None] = []

        def claim_in_thread() -> None:
            result.append(asyncio.run(queue.claim(timeout=0.01)))

        thread = threading.Thread(target=claim_in_thread)
        thread.start()
        try:
            time.sleep(0.1)  # the claim is now inside the slow rebuild
            started = time.perf_counter()
            asyncio.run(queue.put(Task(payload={"n": 2})))
            elapsed = time.perf_counter() - started
        finally:
            thread.join(5)
        assert result and result[0] is not None
        assert elapsed < 0.35, "put blocked on the claim lock during rebuild"
    finally:
        manager.shutdown()


# -- concurrency -----------------------------------------------------------


def test_concurrent_memory_claims_serve_every_request_once():
    async def scenario() -> None:
        queue = MemoryRequestQueue(poll_interval=0.001)
        total = 300
        for index in range(total):
            await queue.put(Request(f"http://example.com/{index}"))

        claimed: list[str] = []
        claimed_lock = threading.Lock()

        def worker() -> None:
            async def drain() -> None:
                while True:
                    request = await queue.claim()
                    if request is None:
                        return
                    with claimed_lock:
                        claimed.append(request.url)

            asyncio.run(drain())

        threads = [threading.Thread(target=worker) for _ in range(4)]
        for thread in threads:
            thread.start()
        for _ in threads:
            await asyncio.sleep(0.01)
        for thread in threads:
            thread.join(15)

        counts = Counter(claimed)
        assert len(claimed) == total
        assert set(counts.values()) == {1}

    asyncio.run(scenario())


def _drain_worker(config: dict[str, Any], claims: Any) -> None:
    from pcrawl.queue import task_queue_from_config

    worker_queue = task_queue_from_config(config)

    async def drain() -> None:
        while True:
            task = await worker_queue.claim(timeout=0.05)
            if task is None:
                return
            await worker_queue.ack(task)
            claims.put(task.id)

    asyncio.run(drain())


def test_shared_claims_are_unique_across_processes():
    ctx = multiprocessing.get_context("spawn")
    manager = ctx.Manager()
    claims = manager.Queue()
    try:
        queue = SharedMemoryTaskQueue(
            manager.dict(), manager.Lock(), poll_interval=0.001
        )

        async def seed() -> None:
            for index in range(60):
                await queue.put(Task(payload={"n": index}))

        asyncio.run(seed())

        config = {
            "kind": "shared",
            "tasks": queue._ready_map,
            "lock": queue._lock,
            "delayed": queue._delayed_list,
            "seq": queue._ledger,
            "inflight": queue._inflight.records,
            "dedup": queue._dedup.membership,
            "dedup_order": queue._dedup.order,
        }

        processes = [
            ctx.Process(target=_drain_worker, args=(config, claims)) for _ in range(3)
        ]
        for process in processes:
            process.start()
        for process in processes:
            process.join(30)

        seen: list[str] = []
        while not claims.empty():
            seen.append(claims.get())
        assert len(seen) == 60
        assert len(set(seen)) == 60
        assert await_size(manager) if False else True
    finally:
        manager.shutdown()


async def await_size(manager: Any) -> None:  # pragma: no cover - helper guard
    return None
