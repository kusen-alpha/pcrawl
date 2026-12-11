from __future__ import annotations

import asyncio
import multiprocessing
import threading
import time

from pcrawl import (
    MemoryRequestQueue,
    MemoryTaskQueue,
    Request,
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
                manager.dict(), manager.Lock(), delayed=manager.list()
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
                manager.dict(),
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


def _shared_task_queue(manager, *, inflight_timeout: float = 0.0, dedup_ttl: float = 0.0):
    return SharedMemoryTaskQueue(
        manager.dict(),
        manager.Lock(),
        delayed=manager.list(),
        inflight=manager.dict(),
        inflight_timeout=inflight_timeout,
        dedup=manager.dict(),
        dedup_order=manager.list(),
        dedup_ttl=dedup_ttl,
    )


def _shared_request_queue(manager, *, inflight_timeout: float = 0.0):
    return SharedMemoryRequestQueue(
        manager.dict(),
        manager.Lock(),
        manager.dict(),
        delayed=manager.list(),
        dedup_order=manager.list(),
        inflight=manager.dict(),
        inflight_timeout=inflight_timeout,
    )


def test_shared_memory_task_queue_requeues_after_inflight_timeout():
    async def scenario():
        ctx = multiprocessing.get_context("spawn")
        manager = ctx.Manager()
        try:
            queue = _shared_task_queue(manager, inflight_timeout=0.15)
            await queue.put(Task(payload={"n": 1}))
            first = await queue.claim(timeout=0.01)
            assert first is not None
            await asyncio.sleep(0.05)
            assert await queue.claim(timeout=0.01) is None

            await asyncio.sleep(0.25)
            second = await queue.claim(timeout=0.1)
            assert second is not None and second.id == first.id
            await queue.ack(second)
            assert await queue.size() == 0
        finally:
            manager.shutdown()

    asyncio.run(scenario())


def test_shared_memory_heartbeat_extends_inflight_deadline():
    async def scenario():
        ctx = multiprocessing.get_context("spawn")
        manager = ctx.Manager()
        try:
            queue = _shared_task_queue(manager, inflight_timeout=0.4)
            await queue.put(Task(payload={"n": 1}))
            first = await queue.claim(timeout=0.01)
            assert first is not None

            await asyncio.sleep(0.2)
            await queue.heartbeat([first.id])
            await asyncio.sleep(0.3)
            assert await queue.claim(timeout=0.01) is None

            await asyncio.sleep(0.35)
            second = await queue.claim(timeout=0.1)
            assert second is not None and second.id == first.id
        finally:
            manager.shutdown()

    asyncio.run(scenario())


def test_shared_memory_request_queue_requeues_after_inflight_timeout():
    async def scenario():
        ctx = multiprocessing.get_context("spawn")
        manager = ctx.Manager()
        try:
            queue = _shared_request_queue(manager, inflight_timeout=0.15)
            assert await queue.put(Request("http://example.com/a")) is True
            first = await queue.claim(timeout=0.01)
            assert first is not None

            await asyncio.sleep(0.25)
            second = await queue.claim(timeout=0.1)
            assert second is not None and second.id == first.id
            await queue.ack(second)
            assert await queue.size() == 0
        finally:
            manager.shutdown()

    asyncio.run(scenario())


def test_shared_memory_nack_returns_claimed_item_immediately():
    async def scenario():
        ctx = multiprocessing.get_context("spawn")
        manager = ctx.Manager()
        try:
            queue = _shared_task_queue(manager, inflight_timeout=60.0)
            await queue.put(Task(payload={"n": 1}))
            first = await queue.claim(timeout=0.01)
            await queue.nack(first)
            second = await queue.claim(timeout=0.1)
            assert second is not None and second.id == first.id
        finally:
            manager.shutdown()

    asyncio.run(scenario())


def test_shared_memory_task_queue_requeues_claims_of_dead_owner():
    async def scenario():
        ctx = multiprocessing.get_context("spawn")
        manager = ctx.Manager()
        try:
            queue = _shared_task_queue(manager, inflight_timeout=60.0)
            queue.bind_owner("worker-a")
            await queue.put(Task(payload={"n": 1}))
            first = await queue.claim(timeout=0.01)
            assert first is not None

            assert await queue.requeue_owner("worker-b") == 0
            assert await queue.size() == 1

            assert await queue.requeue_owner("worker-a") == 1
            second = await queue.claim(timeout=0.1)
            assert second is not None and second.id == first.id
            await queue.ack(second)
            assert await queue.size() == 0
        finally:
            manager.shutdown()

    asyncio.run(scenario())


def test_shared_memory_request_queue_requeues_claims_of_dead_owner():
    async def scenario():
        ctx = multiprocessing.get_context("spawn")
        manager = ctx.Manager()
        try:
            queue = _shared_request_queue(manager, inflight_timeout=60.0)
            queue.bind_owner("worker-a")
            assert await queue.put(Request("http://example.com/a")) is True
            first = await queue.claim(timeout=0.01)
            assert first is not None

            assert await queue.requeue_owner("worker-b") == 0
            assert await queue.size() == 1

            assert await queue.requeue_owner("worker-a") == 1
            second = await queue.claim(timeout=0.1)
            assert second is not None and second.id == first.id
            await queue.ack(second)
            assert await queue.size() == 0
        finally:
            manager.shutdown()

    asyncio.run(scenario())


def test_memory_task_dedup_filters_duplicates():
    async def scenario():
        queue = MemoryTaskQueue(dedup_ttl=60.0)
        assert await queue.put(Task(route="r", payload={"n": 1})) is True
        # Identity fields (id/priority/created_at) do not distinguish tasks.
        assert await queue.put(Task(route="r", payload={"n": 1}, priority=5)) is False
        assert await queue.put(Task(route="r", payload={"n": 2})) is True
        assert await queue.size() == 2

    asyncio.run(scenario())


def test_memory_task_dedup_is_off_by_default():
    async def scenario():
        queue = MemoryTaskQueue()
        assert await queue.put(Task(route="r", payload={"n": 1})) is True
        assert await queue.put(Task(route="r", payload={"n": 1})) is True

    asyncio.run(scenario())


def test_memory_task_dedup_honours_dont_filter():
    async def scenario():
        queue = MemoryTaskQueue(dedup_ttl=60.0)
        assert await queue.put(Task(route="r", payload={"n": 1})) is True
        assert (
            await queue.put(Task(route="r", payload={"n": 1}, dont_filter=True))
            is True
        )

    asyncio.run(scenario())


def test_memory_task_dedup_expires():
    async def scenario():
        queue = MemoryTaskQueue(dedup_ttl=0.05)
        assert await queue.put(Task(route="r", payload={"n": 1})) is True
        assert await queue.put(Task(route="r", payload={"n": 1})) is False
        await asyncio.sleep(0.08)
        assert await queue.put(Task(route="r", payload={"n": 1})) is True

    asyncio.run(scenario())


def test_memory_task_requeue_bypasses_dedup():
    async def scenario():
        queue = MemoryTaskQueue(dedup_ttl=60.0)
        task = Task(route="r", payload={"n": 1})
        assert await queue.put(task) is True
        claimed = await queue.claim(timeout=0.01)
        assert claimed is not None
        await queue.nack(claimed)
        assert await queue.size() == 1
        retried = await queue.claim(timeout=0.01)
        assert retried is not None and retried.id == task.id

    asyncio.run(scenario())


def test_shared_memory_task_dedup():
    async def scenario():
        ctx = multiprocessing.get_context("spawn")
        manager = ctx.Manager()
        try:
            queue = _shared_task_queue(manager, dedup_ttl=60.0)
            assert await queue.put(Task(route="r", payload={"n": 1})) is True
            assert await queue.put(Task(route="r", payload={"n": 1})) is False
            assert await queue.size() == 1
        finally:
            manager.shutdown()

    asyncio.run(scenario())


def test_task_dont_filter_round_trips_through_dict():
    task = Task(route="r", payload={"n": 1}, dont_filter=True)
    restored = Task.from_dict(task.to_dict())
    assert restored.dont_filter is True


def test_memory_request_dedup_expires():
    async def scenario():
        queue = MemoryRequestQueue(dedup_ttl=0.05)
        assert await queue.put(Request("http://example.com/a")) is True
        assert await queue.put(Request("http://example.com/a")) is False
        await asyncio.sleep(0.08)
        assert await queue.put(Request("http://example.com/a")) is True

    asyncio.run(scenario())


def test_memory_request_dedup_capacity_evicts_oldest():
    async def scenario():
        queue = MemoryRequestQueue(dedup_ttl=0, dedup_capacity=2)
        assert await queue.put(Request("http://example.com/a")) is True
        assert await queue.put(Request("http://example.com/b")) is True
        assert await queue.put(Request("http://example.com/a")) is False
        assert await queue.put(Request("http://example.com/c")) is True
        assert await queue.put(Request("http://example.com/a")) is True

    asyncio.run(scenario())


def test_priority_queue_keeps_fifo_among_equal_priorities():
    async def scenario():
        queue = MemoryTaskQueue(order="priority")
        for n in range(1, 4):
            await queue.put(Task(payload={"n": n}, priority=5))
        await queue.put(Task(payload={"n": 4}, priority=9))
        order = [(await queue.claim()).payload["n"] for _ in range(4)]
        assert order == [4, 1, 2, 3]

    asyncio.run(scenario())


def test_priority_queue_nack_delay_reinserts_by_priority():
    async def scenario():
        queue = MemoryTaskQueue(order="priority")
        await queue.put(Task(payload={"n": 1}, priority=1))
        low = await queue.claim()
        await queue.put(Task(payload={"n": 2}, priority=7))
        await queue.nack(low, delay=0.05)
        first = await queue.claim(timeout=0.5)
        second = await queue.claim(timeout=0.5)
        assert first.payload["n"] == 2
        assert second.payload["n"] == 1

    asyncio.run(scenario())


def test_shared_memory_priority_queue_claims_in_priority_order():
    async def scenario():
        ctx = multiprocessing.get_context("spawn")
        manager = ctx.Manager()
        try:
            queue = SharedMemoryTaskQueue(
                manager.dict(),
                manager.Lock(),
                order="priority",
                delayed=manager.list(),
                inflight=manager.dict(),
            )
            for n, priority in ((1, 2), (2, 5), (3, 5), (4, 9)):
                await queue.put(Task(payload={"n": n}, priority=priority))
            order = [(await queue.claim()).payload["n"] for _ in range(4)]
            assert order == [4, 2, 3, 1]
        finally:
            manager.shutdown()

    asyncio.run(scenario())


def test_memory_request_ready_size_excludes_claimed_work():
    async def scenario():
        queue = MemoryRequestQueue(poll_interval=0.001)
        assert await queue.put(Request("http://example.com/a")) is True
        assert await queue.put(Request("http://example.com/b")) is True
        claimed = await queue.claim(timeout=0.01)
        assert claimed is not None
        # Memory queues hold no processing table: a claim leaves the queue.
        assert await queue.ready_size() == 1
        assert await queue.size() == 1
        assert await queue.claimed_count() == 1
        await queue.ack(claimed)
        assert await queue.claimed_count() == 1

    asyncio.run(scenario())


def test_shared_memory_request_ready_size_excludes_claimed_work():
    async def scenario():
        ctx = multiprocessing.get_context("spawn")
        manager = ctx.Manager()
        try:
            queue = _shared_request_queue(manager, inflight_timeout=60.0)
            assert await queue.put(Request("http://example.com/a")) is True
            assert await queue.put(Request("http://example.com/b")) is True
            claimed = await queue.claim(timeout=0.01)
            assert claimed is not None
            assert await queue.ready_size() == 1
            assert await queue.size() == 2
            assert await queue.claimed_count() == 1
        finally:
            manager.shutdown()

    asyncio.run(scenario())


def test_zero_timeout_claim_skips_the_executor_even_while_a_wait_is_pending():
    async def scenario():
        queue = MemoryTaskQueue()
        waiter = asyncio.create_task(queue.claim(timeout=0.5))
        await asyncio.sleep(0.05)

        started = time.monotonic()
        assert await queue.claim(timeout=0.0) is None
        assert time.monotonic() - started < 0.2
        assert await waiter is None

    asyncio.run(scenario())


def test_blocking_memory_claims_wait_on_a_dedicated_thread():
    async def scenario():
        task_queue = MemoryTaskQueue()
        request_queue = MemoryRequestQueue()
        await task_queue.put(Task(payload={"n": 1}))
        assert await request_queue.put(Request("http://example.com/a")) is True

        assert await task_queue.claim(timeout=1.0) is not None
        assert await request_queue.claim(timeout=1.0) is not None

        names = {thread.name for thread in threading.enumerate()}
        assert any(name.startswith("pcrawl-claim") for name in names)

        await task_queue.close()
        await request_queue.close()

    asyncio.run(scenario())
