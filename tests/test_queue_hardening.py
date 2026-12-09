from __future__ import annotations

import asyncio
import multiprocessing
import time

import pytest

from pcrawl import (
    MemoryRequestQueue,
    MemoryTaskQueue,
    Request,
    Settings,
    SharedMemoryRequestQueue,
    SharedMemoryTaskQueue,
    Task,
)


def test_memory_task_queue_delayed_nack_does_not_block_claim():
    async def scenario():
        queue = MemoryTaskQueue()
        await queue.put(Task(payload={"n": 1}))
        task = await queue.claim(timeout=0.01)
        assert task is not None

        started = time.monotonic()
        await queue.nack(task, delay=0.2)
        assert await queue.claim(timeout=0.02) is None
        assert time.monotonic() - started < 0.5
        assert await queue.size() == 1

        retried = await queue.claim(timeout=1.0)
        assert retried is not None and retried.id == task.id

    asyncio.run(scenario())


def test_memory_request_queue_delayed_nack_does_not_block_claim():
    async def scenario():
        queue = MemoryRequestQueue()
        assert await queue.put(Request("http://example.com/a")) is True
        request = await queue.claim(timeout=0.01)
        assert request is not None

        await queue.nack(request, delay=0.2)
        assert await queue.claim(timeout=0.02) is None
        assert await queue.size() == 1
        retried = await queue.claim(timeout=1.0)
        assert retried is not None and retried.id == request.id

    asyncio.run(scenario())


def test_memory_claim_wakes_on_put_instead_of_polling():
    async def scenario():
        queue = MemoryTaskQueue()

        async def producer():
            await asyncio.sleep(0.05)
            await queue.put(Task(payload={"n": 1}))

        producer_task = asyncio.create_task(producer())
        started = time.monotonic()
        task = await queue.claim(timeout=2.0)
        await producer_task
        assert task is not None
        assert time.monotonic() - started < 1.0

    asyncio.run(scenario())


def test_shared_memory_task_queue_delayed_nack():
    async def scenario():
        ctx = multiprocessing.get_context("spawn")
        manager = ctx.Manager()
        try:
            queue = SharedMemoryTaskQueue(
                manager.list(), manager.Lock(), delayed=manager.list()
            )
            await queue.put(Task(payload={"n": 1}))
            task = await queue.claim(timeout=0.01)
            assert task is not None

            await queue.nack(task, delay=0.15)
            assert await queue.size() == 1
            retried = await queue.claim(timeout=1.0)
            assert retried is not None and retried.id == task.id
        finally:
            manager.shutdown()

    asyncio.run(scenario())


def test_shared_memory_request_queue_delayed_nack():
    async def scenario():
        ctx = multiprocessing.get_context("spawn")
        manager = ctx.Manager()
        try:
            queue = SharedMemoryRequestQueue(
                manager.list(),
                manager.Lock(),
                manager.dict(),
                delayed=manager.list(),
            )
            assert await queue.put(Request("http://example.com/a")) is True
            request = await queue.claim(timeout=0.01)
            assert request is not None

            await queue.nack(request, delay=0.15)
            assert await queue.size() == 1
            retried = await queue.claim(timeout=1.0)
            assert retried is not None and retried.id == request.id
        finally:
            manager.shutdown()

    asyncio.run(scenario())


def _fake_redis(monkeypatch):
    pytest.importorskip("fakeredis")
    import redis.asyncio as redis_async
    from fakeredis.aioredis import FakeRedis

    fake = FakeRedis(decode_responses=True)
    monkeypatch.setattr(
        redis_async.Redis,
        "from_url",
        classmethod(lambda cls, url, decode_responses=True: fake),
    )
    return fake


def test_redis_request_queue_dedup_is_atomic_and_expires(monkeypatch):
    from pcrawl import RedisRequestQueue

    _fake_redis(monkeypatch)

    async def scenario():
        settings = Settings(
            queue_backend="redis",
            request_dedup_ttl=0.05,
            claim_poll_interval=0.001,
        )
        queue = RedisRequestQueue(settings)
        assert await queue.put(Request("http://example.com/a")) is True
        assert await queue.put(Request("http://example.com/a")) is False
        await asyncio.sleep(0.08)
        assert await queue.put(Request("http://example.com/a")) is True
        await queue.close()

    asyncio.run(scenario())


def test_redis_task_queue_delayed_nack_requeues(monkeypatch):
    from pcrawl import RedisTaskQueue

    _fake_redis(monkeypatch)

    async def scenario():
        settings = Settings(
            queue_backend="redis",
            claim_poll_interval=0.005,
            visibility_timeout=1.0,
        )
        queue = RedisTaskQueue(settings)
        await queue.put(Task(payload={"n": 1}))
        task = await queue.claim(timeout=0.1)
        assert task is not None

        await queue.nack(task, delay=0.05)
        assert await queue.claim(timeout=0.01) is None
        retried = await queue.claim(timeout=1.0)
        assert retried is not None and retried.id == task.id
        await queue.close()

    asyncio.run(scenario())
